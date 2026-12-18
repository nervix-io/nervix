//! Tests of `list_range` compiled into programs.
//!
//! Layer: test harness.
//!
//! - **Owns.** The items `list_range` selects from fixed and variable lists, its typed nulls, the
//!   calls refused when a program compiles, and its property against an independent reference
//!   selection.
//! - **Depends on.** The VM compiler, the runtime and the semantic program parser.
//! - **Must not know.** How the kernel lays out the selected items.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, ListArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, FieldRef, Schema};
use nervix_primitives::sync::StdArc;

use super::execute_program_sync;
use crate::{
    CompileBinding, CompileError, CompiledProgram, TypedArray, TypedBatch,
    compile_program_for_bindings, test_support::parse_program,
};

fn item(data_type: DataType) -> FieldRef {
    StdArc::new(Field::new("item", data_type, false))
}

/// The pairs a list of `ARRAY<I64, 2>` holds.
fn pair_type() -> DataType {
    DataType::FixedSizeList(item(DataType::Int64), 2)
}

/// Compiles `SET result = <call>` over `input`, with a `VEC` of `element` as the result.
fn compile(
    call: &str,
    input: &StdArc<Schema>,
    element: DataType,
) -> error_stack::Result<CompiledProgram, CompileError> {
    let program =
        parse_program(&format!("SET result = {call}")).expect("each test call parses and lowers");
    let mut fields = Vec::new();
    for field in input.fields() {
        fields.push(field.as_ref().clone());
    }
    fields.push(Field::new("result", DataType::List(item(element)), true));
    compile_program_for_bindings(
        &program,
        StdArc::new(Schema::new(fields)),
        [CompileBinding::writable("input", input.clone())],
    )
}

/// Runs `program` over `columns` and returns its result column and whether every row succeeded.
fn execute(
    program: &CompiledProgram,
    input: &StdArc<Schema>,
    columns: Vec<TypedArray>,
) -> (ListArray, bool) {
    let batch = TypedBatch::try_new(input.clone(), columns).expect("the columns match the schema");
    let output = execute_program_sync(program, &batch).expect("the program executes");
    let result = output
        .schema()
        .index_of("result")
        .expect("the output schema declares the result field");
    let TypedArray::Generic(result) = output.column(result) else {
        panic!("list_range yields a list column");
    };
    let result = result
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("list_range yields a VEC")
        .clone();
    (result, output.errors().is_error_free())
}

/// A `VEC<I64>` column of required items, one row per list.
fn integer_lists(rows: &[Option<Vec<i64>>]) -> ArrayRef {
    let mut values = Vec::new();
    let mut lengths = Vec::with_capacity(rows.len());
    let mut validity = Vec::with_capacity(rows.len());
    for row in rows {
        let items = row.as_deref().unwrap_or_default();
        values.extend_from_slice(items);
        lengths.push(items.len());
        validity.push(row.is_some());
    }
    StdArc::new(
        ListArray::try_new(
            item(DataType::Int64),
            OffsetBuffer::from_lengths(lengths),
            StdArc::new(Int64Array::from(values)),
            Some(NullBuffer::from(validity)),
        )
        .expect("the lengths cover exactly the listed items"),
    )
}

/// The `I64` items of one result row.
fn integers(result: &ListArray, row: usize) -> Vec<i64> {
    let items = result.value(row);
    let items = items
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("the items keep their I64 type");
    items.values().to_vec()
}

#[test]
fn a_start_and_a_length_select_consecutive_items_counted_from_zero() {
    let input = StdArc::new(Schema::new(vec![Field::new(
        "values",
        DataType::List(item(DataType::Int64)),
        true,
    )]));
    let lists = integer_lists(&[Some(vec![10, 20, 30, 40])]);
    for (call, expected) in [
        ("list_range(input.values, 1, 2)", vec![20, 30]),
        ("list_range(input.values, 2, 1)", vec![30]),
        (
            "LIST_RANGE(input.values, 0, 9223372036854775807)",
            vec![10, 20, 30, 40],
        ),
        (
            "list_range(input.values, -9223372036854775807, 2)",
            vec![10, 20],
        ),
        ("list_range(input.values, 4, 1)", vec![]),
        ("list_range(input.values, 1, 0)", vec![]),
        ("list_range(input.values, 1, -1)", vec![]),
    ] {
        let program = compile(call, &input, DataType::Int64).expect("each call compiles");
        let (result, succeeded) =
            execute(&program, &input, vec![TypedArray::Generic(lists.clone())]);
        assert!(succeeded, "{call} fails no row");
        assert_eq!(integers(&result, 0), expected, "{call}");
    }
}

#[test]
fn a_call_is_refused_when_its_bounds_or_its_list_are_not_what_it_reads() {
    let input = StdArc::new(Schema::new(vec![
        Field::new("values", DataType::List(item(DataType::Int64)), true),
        Field::new("number", DataType::Int64, true),
        Field::new("fraction", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
    ]));
    for (call, refusal) in [
        (
            "list_range(input.values, input.fraction, 1)",
            "function 'list_range' requires integer input",
        ),
        (
            "list_range(input.values, 0, input.text)",
            "function 'list_range' requires integer input",
        ),
        (
            "list_range(input.number, 0, 1)",
            "function 'list_range' requires ARRAY or VEC input",
        ),
        (
            "list_range(input.values, 1)",
            "unknown function 'list_range' with arity 2",
        ),
    ] {
        let refused =
            compile(call, &input, DataType::Int64).expect_err("the call is refused when compiled");
        let message = &refused.current_context().message;
        assert!(message.starts_with(refusal), "{call}: {message}");
    }
}

#[test]
fn list_range_joins_the_completion_catalog_and_reads_in_any_case() {
    let names = crate::program::FunctionName::ordinary_completion_names();
    assert!(names.binary_search(&"list_range".to_string()).is_ok());
    for spelling in ["list_range", "LIST_RANGE", "List_Range"] {
        assert_eq!(
            crate::program::FunctionName::parse(spelling).as_str(),
            "list_range",
            "{spelling}"
        );
    }
}

// --- The registered property -------------------------------------------------------------------

/// An integer type a bound column holds.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum Width {
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
}

impl Width {
    fn data_type(self) -> DataType {
        match self {
            Self::I8 => DataType::Int8,
            Self::I16 => DataType::Int16,
            Self::I32 => DataType::Int32,
            Self::I64 => DataType::Int64,
            Self::U8 => DataType::UInt8,
            Self::U16 => DataType::UInt16,
            Self::U32 => DataType::UInt32,
            Self::U64 => DataType::UInt64,
        }
    }

    /// The least and the greatest value the type holds.
    fn limits(self) -> (i128, i128) {
        match self {
            Self::I8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
            Self::I16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
            Self::I32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
            Self::I64 => (i128::from(i64::MIN), i128::from(i64::MAX)),
            Self::U8 => (0, i128::from(u8::MAX)),
            Self::U16 => (0, i128::from(u16::MAX)),
            Self::U32 => (0, i128::from(u32::MAX)),
            Self::U64 => (0, i128::from(u64::MAX)),
        }
    }

    /// A column of this type holding `values`, which lie within its limits.
    fn column(self, values: &[Option<i128>]) -> ArrayRef {
        fn narrowed<T>(values: &[Option<i128>]) -> Vec<Option<T>>
        where
            T: TryFrom<i128>,
            T::Error: std::fmt::Debug,
        {
            let mut narrowed = Vec::with_capacity(values.len());
            for value in values {
                let value = value.map(|value| {
                    T::try_from(value).expect("a generated bound lies within its type's limits")
                });
                narrowed.push(value);
            }
            narrowed
        }
        match self {
            Self::I8 => StdArc::new(Int8Array::from(narrowed::<i8>(values))),
            Self::I16 => StdArc::new(Int16Array::from(narrowed::<i16>(values))),
            Self::I32 => StdArc::new(Int32Array::from(narrowed::<i32>(values))),
            Self::I64 => StdArc::new(Int64Array::from(narrowed::<i64>(values))),
            Self::U8 => StdArc::new(UInt8Array::from(narrowed::<u8>(values))),
            Self::U16 => StdArc::new(UInt16Array::from(narrowed::<u16>(values))),
            Self::U32 => StdArc::new(UInt32Array::from(narrowed::<u32>(values))),
            Self::U64 => StdArc::new(UInt64Array::from(narrowed::<u64>(values))),
        }
    }
}

/// Where a call reads one of its bounds.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum BoundOperand {
    /// A column of this type, with a value or a null in each row.
    Column(Width),
    /// One value every row shares, written as a literal in the call.
    Literal(LiteralBound),
}

/// The value a literal bound writes.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum LiteralBound {
    /// A position or count within reach of the generated lists' lengths, of either sign.
    Near(u8),
    /// Any `I16` value, its extremes included.
    Any(i16),
}

impl LiteralBound {
    fn value(self) -> i128 {
        match self {
            Self::Near(value) => near(value),
            Self::Any(value) => i128::from(value),
        }
    }
}

/// A position or count from -2 to 7, around the lengths of the generated lists.
fn near(value: u8) -> i128 {
    i128::from(value % 10) - 2
}

/// A bound one row holds in a bound column.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum GeneratedBound {
    Null,
    /// A position or count within reach of the generated lists' lengths, of either sign.
    Near(u8),
    /// Any value, held at the nearest limit of the column's type, so its extremes come up.
    Any(i128),
}

impl GeneratedBound {
    fn within(self, width: Width) -> Option<i128> {
        let (least, greatest) = width.limits();
        match self {
            Self::Null => None,
            Self::Near(value) => Some(near(value).clamp(least, greatest)),
            Self::Any(value) => Some(value.clamp(least, greatest)),
        }
    }
}

/// The items a generated list holds.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum Items {
    /// `F64` items of every bit pattern: NaN payloads, signed zeros and infinities included.
    Floats,
    /// `ARRAY<I64, 2>` items, so a range carries nested values whole.
    Pairs,
}

impl Items {
    fn data_type(self) -> DataType {
        match self {
            Self::Floats => DataType::Float64,
            Self::Pairs => pair_type(),
        }
    }

    /// A child array holding one item for each of `bits`.
    fn array(self, bits: &[u64]) -> ArrayRef {
        match self {
            Self::Floats => {
                let mut values = Vec::with_capacity(bits.len());
                for value in bits {
                    values.push(f64::from_bits(*value));
                }
                StdArc::new(Float64Array::from(values))
            }
            Self::Pairs => {
                let mut values = Vec::with_capacity(bits.len().saturating_mul(2));
                for value in bits {
                    let first = value.cast_signed();
                    values.push(first);
                    values.push(!first);
                }
                StdArc::new(
                    FixedSizeListArray::try_new(
                        item(DataType::Int64),
                        2,
                        StdArc::new(Int64Array::from(values)),
                        None,
                    )
                    .expect("every pair holds two values"),
                )
            }
        }
    }
}

/// The container of a generated list column.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum Container {
    Vec,
    /// An `ARRAY` of one to four items.
    Array(u8),
}

impl Container {
    fn length(self) -> Option<usize> {
        match self {
            Self::Vec => None,
            Self::Array(size) => Some(usize::from(size % 4) + 1),
        }
    }
}

/// One generated row: whether its list is present, its items' bits, and its bounds where a
/// column holds them.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct GeneratedRow {
    valid: bool,
    #[generator(bolero::generator::produce_with::<Vec<u64>>().len(0_usize..=6))]
    items: Vec<u64>,
    start: GeneratedBound,
    length: GeneratedBound,
}

/// A generated call: its list column, the leading rows a slice of the batch skips, and where it
/// reads each bound.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct GeneratedCall {
    items: Items,
    container: Container,
    #[generator(bolero::generator::produce_with::<Vec<GeneratedRow>>().len(1_usize..=12))]
    rows: Vec<GeneratedRow>,
    /// Whether a null `VEC` row keeps items beneath it, which Arrow allows.
    hidden_items: bool,
    start: BoundOperand,
    length: BoundOperand,
    skipped: u8,
}

/// The rows a slice of the batch keeps: every row after the skipped ones, at least the last.
fn kept_rows(rows: usize, skipped: u8) -> std::ops::Range<usize> {
    usize::from(skipped) % rows..rows
}

/// The items a reference selection takes from a list of `count` items: from the start, clipped
/// to zero and to the end, as many as the length, clipped to zero and to what remains.
fn reference_range(count: usize, start: i128, length: i128) -> std::ops::Range<usize> {
    let count = i128::try_from(count).expect("a generated list is short");
    let first = start.clamp(0, count);
    let last = first.saturating_add(length.max(0)).min(count);
    let first = usize::try_from(first).expect("the first item lies within the list");
    let last = usize::try_from(last).expect("the last item lies within the list");
    first..last
}

impl GeneratedCall {
    /// Each row's item bits, with an `ARRAY` row padded or cut to its length.
    fn row_items(&self) -> Vec<Vec<u64>> {
        let mut rows = Vec::with_capacity(self.rows.len());
        for row in &self.rows {
            let mut items = row.items.clone();
            if let Some(length) = self.container.length() {
                items.resize(length, 0);
            } else if !row.valid && !self.hidden_items {
                items.clear();
            }
            rows.push(items);
        }
        rows
    }

    /// The list column over every generated row.
    fn list_column(&self, items: &[Vec<u64>]) -> ArrayRef {
        let mut bits = Vec::new();
        let mut lengths = Vec::with_capacity(items.len());
        let mut validity = Vec::with_capacity(items.len());
        for (row, row_items) in self.rows.iter().zip(items) {
            bits.extend_from_slice(row_items);
            lengths.push(row_items.len());
            validity.push(row.valid);
        }
        let nulls = validity
            .contains(&false)
            .then(|| NullBuffer::from(validity));
        let children = self.items.array(&bits);
        match self.container.length() {
            Some(length) => StdArc::new(
                FixedSizeListArray::try_new(
                    item(self.items.data_type()),
                    i32::try_from(length).expect("a generated ARRAY is at most four long"),
                    children,
                    nulls,
                )
                .expect("every ARRAY row holds exactly its length"),
            ),
            None => StdArc::new(
                ListArray::try_new(
                    item(self.items.data_type()),
                    OffsetBuffer::from_lengths(lengths),
                    children,
                    nulls,
                )
                .expect("the lengths cover exactly the generated items"),
            ),
        }
    }

    /// Where the call reads `operand`, and the bound of every generated row.
    fn bound(
        &self,
        operand: BoundOperand,
        name: &str,
        row: fn(&GeneratedRow) -> GeneratedBound,
    ) -> (String, Vec<Option<i128>>) {
        let mut values = Vec::with_capacity(self.rows.len());
        match operand {
            BoundOperand::Column(width) => {
                for generated in &self.rows {
                    values.push(row(generated).within(width));
                }
                (format!("input.{name}"), values)
            }
            BoundOperand::Literal(literal) => {
                let value = literal.value();
                values.resize(self.rows.len(), Some(value));
                (value.to_string(), values)
            }
        }
    }
}

/// Every row `list_range` returns holds exactly the items a reference selection takes from the
/// generated list, by value and by bits, in a `VEC` of the list's own item type; a null list or a
/// null bound gives a null row and no row fails, whatever items a null list hides.
#[test]
fn bolero_list_range_selects_what_a_reference_selection_selects() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<GeneratedCall>()
        .for_each(|call| {
            let items = call.row_items();
            let kept = kept_rows(items.len(), call.skipped);
            let (start_text, starts) = call.bound(call.start, "start", |row| row.start);
            let (length_text, lengths) = call.bound(call.length, "length", |row| row.length);

            let list = call.list_column(&items);
            let mut fields = vec![Field::new("values", list.data_type().clone(), true)];
            let mut columns = vec![TypedArray::Generic(list.slice(kept.start, kept.len()))];
            for (operand, name, values) in [
                (call.start, "start", &starts),
                (call.length, "length", &lengths),
            ] {
                let BoundOperand::Column(width) = operand else {
                    continue;
                };
                fields.push(Field::new(name, width.data_type(), true));
                let column = width.column(values).slice(kept.start, kept.len());
                columns.push(
                    TypedArray::try_from_array_ref(column)
                        .expect("an integer column has a register type"),
                );
            }
            let input = StdArc::new(Schema::new(fields));
            let program = compile(
                &format!("list_range(input.values, {start_text}, {length_text})"),
                &input,
                call.items.data_type(),
            )
            .expect("a list and two integer bounds compile");
            let (result, succeeded) = execute(&program, &input, columns);

            assert!(succeeded, "list_range fails no row");
            assert_eq!(result.len(), kept.len());
            assert_eq!(
                result.data_type(),
                &DataType::List(item(call.items.data_type())),
                "list_range returns a VEC of the list's own item type"
            );
            result
                .to_data()
                .validate_full()
                .expect("the result is a valid Arrow column");
            for (index, row) in kept.clone().enumerate() {
                let selected = match (call.rows[row].valid, starts[row], lengths[row]) {
                    (true, Some(start), Some(length)) => {
                        Some(reference_range(items[row].len(), start, length))
                    }
                    _ => None,
                };
                let Some(selected) = selected else {
                    assert!(result.is_null(index), "row {row} is null");
                    continue;
                };
                assert!(result.is_valid(index), "row {row} holds a list");
                let expected = call.items.array(&items[row][selected]);
                let actual = result.value(index);
                assert_eq!(actual.as_ref(), expected.as_ref(), "row {row}");
                if let Items::Floats = call.items {
                    let actual = actual
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .expect("F64 items stay F64");
                    let mut actual_bits = Vec::with_capacity(actual.len());
                    for value in actual.values() {
                        actual_bits.push(value.to_bits());
                    }
                    let expected = expected
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .expect("the reference holds F64 items");
                    let mut expected_bits = Vec::with_capacity(expected.len());
                    for value in expected.values() {
                        expected_bits.push(value.to_bits());
                    }
                    assert_eq!(actual_bits, expected_bits, "row {row} keeps every bit");
                }
            }
        });
}
