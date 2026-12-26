use std::{hint::black_box, net::IpAddr};

use arch_into::ArchInto as _;
use arrow_array::{
    BinaryArray, BooleanArray, DurationNanosecondArray, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, ListArray, StringArray, TimestampNanosecondArray, UInt32Array,
    types::Int64Type,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use error_stack::ResultExt as _;
use meticulous::ResultExt as _;
use nervix_approx_into::ApproxInto as _;
use nervix_execution::Executor;
use nervix_models::Timestamp;
use nervix_primitives::sync::{Arc, StdArc};
use nervix_vm::{
    CompileBinding, CompileOptions, CompiledProgram, ExecutionContext, FunctionExecutionPolicy,
    FunctionInjector, InjectedResult, OutputMode, RowErrorMask, RowSelection, RuntimeError,
    SMALL_SET_CAPACITY, SemanticScopePolicy, TypedArray, TypedBatch, VmInlineRowLimit,
    compile_program_with_options_for_bindings, execute_program_with_selection_in_context,
    lower_route_construction,
    program::{FunctionName, Program, Span, SpannedNode},
};
use thiserror::Error;

#[path = "vm/workloads.rs"]
mod workloads;

#[path = "vm/list_statistics.rs"]
mod list_statistics;

#[path = "vm/list_arithmetic.rs"]
mod list_arithmetic;
#[path = "vm/list_shapes.rs"]
mod list_shapes;

#[path = "vm/conversions.rs"]
mod conversions;
#[path = "vm/decimal_arithmetic.rs"]
mod decimal_arithmetic;
#[path = "vm/list_conversions.rs"]
mod list_conversions;
#[path = "vm/node_selectors.rs"]
mod node_selectors;

#[cfg(feature = "benchmark-allocations")]
#[path = "vm/allocation_probe.rs"]
mod allocation_probe;

/// Row counts spanning `VmInlineRowLimit::DEFAULT` so the sweep shows both the
/// amortization curve below it and the cost of the executor hop above it.
const SWEEP_ROW_COUNTS: [usize; 8] = [1, 8, 64, 256, 1_024, 4_096, 16_384, 65_536];

#[derive(Debug, Error)]
enum BenchmarkProgramError {
    #[error("benchmark route construction could not be parsed")]
    ParseRouteConstruction,
    #[error("benchmark route construction could not be lowered")]
    LowerRouteConstruction,
}

type BenchmarkProgramResult<T> = error_stack::Result<T, BenchmarkProgramError>;

/// The runtime a benchmark drives the VM on, and the executor a node would admit offloaded
/// executions through. The executor is built once, so a measured execution pays admission but not
/// the executor's construction.
struct BenchmarkRuntime {
    runtime: nervix_primitives::runtime::Runtime,
    executor: Executor,
}

impl BenchmarkRuntime {
    fn execute(
        &self,
        program: &Arc<CompiledProgram>,
        batch: &TypedBatch,
    ) -> error_stack::Result<TypedBatch, RuntimeError> {
        let context = ExecutionContext::new(Timestamp::from_unix_nanos(0));
        self.execute_in(program, batch, &context)
    }

    fn execute_in(
        &self,
        program: &Arc<CompiledProgram>,
        batch: &TypedBatch,
        context: &ExecutionContext,
    ) -> error_stack::Result<TypedBatch, RuntimeError> {
        let executed = self
            .runtime
            .block_on(execute_program_with_selection_in_context(
                &self.executor,
                program,
                batch,
                context,
            ))?;
        Ok(executed.batch)
    }
}

/// Answers `read_header` with the header name it is given, as operator code the node cannot bound
/// would, the way every UDF call is: its program is admitted to the executor's place for such code
/// whatever the batch size, so the benchmark measures that admission and nothing the call computes.
#[derive(Debug)]
struct UnboundedEchoInjector;

impl FunctionInjector for UnboundedEchoInjector {
    fn execution_policy(&self, _function: &FunctionName) -> FunctionExecutionPolicy {
        FunctionExecutionPolicy::Unbounded
    }

    fn inject_with_context(
        &self,
        _function: &FunctionName,
        arguments: &[TypedArray],
        _rows: &RowSelection,
        _span: Span,
        _now: Timestamp,
        _prior_error_rows: RowErrorMask<'_>,
    ) -> error_stack::Result<InjectedResult, RuntimeError> {
        let [names] = arguments else {
            panic!("read_header receives one argument");
        };
        Ok(InjectedResult::success(names.clone()))
    }
}

fn compile_unbounded_call() -> Arc<CompiledProgram> {
    let parsed = parse_program("SET route = read_header(input.header_name)")
        .assured("the unbounded call program parses");
    let input_schema = StdArc::new(Schema::new(vec![
        Field::new("header_name", DataType::Utf8, false),
        Field::new("route", DataType::Utf8, true),
    ]));
    let compiled = compile_program_with_options_for_bindings(
        &parsed,
        input_schema.clone(),
        [CompileBinding::writable("input", input_schema)],
        CompileOptions {
            allow_header_reads: true,
            ..CompileOptions::default()
        },
    )
    .assured("the unbounded call program compiles");
    Arc::new(compiled)
}

fn unbounded_call_batch(rows: usize) -> TypedBatch {
    let input_schema = StdArc::new(Schema::new(vec![
        Field::new("header_name", DataType::Utf8, false),
        Field::new("route", DataType::Utf8, true),
    ]));
    let names = StringArray::from_iter_values((0..rows).map(|row| format!("header-{row}")));
    let routes = StringArray::from(vec![None::<&str>; rows]);
    TypedBatch::try_new(
        input_schema,
        vec![TypedArray::Utf8(names), TypedArray::Utf8(routes)],
    )
    .assured("the unbounded call batch matches its schema")
}

/// A program whose one call is operator code the node cannot bound, such as a UDF, runs on the
/// executor's place for such code at every batch size. A single row shows what that admission
/// costs a call on its own, and 1,024 rows what it costs among the batch's work.
fn unbounded_call_benches(c: &mut Criterion) {
    let compiled = compile_unbounded_call();
    let runtime = benchmark_runtime();
    let context = ExecutionContext {
        now: Timestamp::from_unix_nanos(0),
        injector: Some(Arc::new(Box::new(UnboundedEchoInjector))),
    };
    let mut group = c.benchmark_group("execute_program_unbounded_call");
    for rows in [1, 1_024] {
        let batch = unbounded_call_batch(rows);
        group.throughput(Throughput::Elements(rows.arch_into()));
        group.bench_with_input(BenchmarkId::from_parameter(rows), &batch, |b, batch| {
            b.iter(|| runtime.execute_in(black_box(&compiled), black_box(batch), &context))
        });
    }
    group.finish();
}

fn parse_program(source: &str) -> BenchmarkProgramResult<SpannedNode<Program>> {
    parse_program_with_namespaces(source, SemanticScopePolicy::read_write("input", "input"))
}

fn parse_program_with_namespaces(
    source: &str,
    scope_policy: SemanticScopePolicy<'_>,
) -> BenchmarkProgramResult<SpannedNode<Program>> {
    let construction = nervix_plexus::parse_route_construction(source)
        .change_context(BenchmarkProgramError::ParseRouteConstruction)?;
    lower_route_construction(&construction, scope_policy)
        .change_context(BenchmarkProgramError::LowerRouteConstruction)
}

fn benchmark_row_i64(row: usize) -> i64 {
    i64::try_from(row).assured("benchmark row counts are fixed below i64::MAX")
}

fn arithmetic_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("left", DataType::Int64, true),
        Field::new("right", DataType::Int64, true),
        Field::new("divisor", DataType::Int64, true),
        Field::new("keep", DataType::Boolean, true),
    ]))
}

fn arithmetic_output_schema() -> StdArc<Schema> {
    let mut fields = arithmetic_schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.extend([
        Field::new("total", DataType::Int64, true),
        Field::new("quotient", DataType::Int64, true),
        Field::new("magnitude", DataType::Int64, true),
    ]);
    StdArc::new(Schema::new(fields))
}

fn arithmetic_batch(row_count: usize) -> TypedBatch {
    let left =
        Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row % 97) + 1)));
    let right =
        Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row % 13) + 3)));
    let divisor =
        Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row % 7) + 1)));
    let keep = BooleanArray::from_iter((0..row_count).map(|row| Some(row % 3 != 0)));

    TypedBatch::try_new(
        arithmetic_schema(),
        vec![
            TypedArray::Int64(left),
            TypedArray::Int64(right),
            TypedArray::Int64(divisor),
            TypedArray::Boolean(keep),
        ],
    )
    .expect("benchmark batch must build")
}

fn float_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("left", DataType::Float64, true),
        Field::new("right", DataType::Float64, true),
        Field::new("divisor", DataType::Float64, true),
    ]))
}

fn float_arithmetic_output_schema() -> StdArc<Schema> {
    let mut fields = float_schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.extend([
        Field::new("total", DataType::Float64, true),
        Field::new("difference", DataType::Float64, true),
        Field::new("product", DataType::Float64, true),
        Field::new("quotient", DataType::Float64, true),
        Field::new("remainder", DataType::Float64, true),
    ]);
    StdArc::new(Schema::new(fields))
}

fn nullable_cast_output_schema() -> StdArc<Schema> {
    let mut fields = float_schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.extend([
        Field::new("left_int", DataType::Int64, true),
        Field::new("right_f32", DataType::Float32, true),
    ]);
    StdArc::new(Schema::new(fields))
}

fn float_batch(row_count: usize) -> TypedBatch {
    let left = Float64Array::from_iter(
        (0..row_count).map(|row| (row % 17 != 0).then_some((row % 97).approx_into::<f64>() + 1.25)),
    );
    let right = Float64Array::from_iter(
        (0..row_count).map(|row| (row % 19 != 0).then_some((row % 13).approx_into::<f64>() + 0.5)),
    );
    let divisor = Float64Array::from_iter(
        (0..row_count).map(|row| (row % 23 != 0).then_some((row % 7).approx_into::<f64>() + 1.0)),
    );

    TypedBatch::try_new(
        float_schema(),
        vec![
            TypedArray::Float64(left),
            TypedArray::Float64(right),
            TypedArray::Float64(divisor),
        ],
    )
    .expect("benchmark batch must build")
}

fn string_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("primary", DataType::Utf8, true),
        Field::new("fallback", DataType::Utf8, true),
        Field::new("text", DataType::Utf8, true),
        Field::new("needle", DataType::Utf8, true),
        Field::new("prefix", DataType::Utf8, true),
        Field::new("suffix", DataType::Utf8, true),
        Field::new("number", DataType::Int64, true),
        Field::new("numeric_text", DataType::Utf8, true),
    ]))
}

fn string_output_schema() -> StdArc<Schema> {
    let mut fields = string_schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.extend([
        Field::new("chosen", DataType::Utf8, true),
        Field::new("was_null", DataType::Boolean, true),
        Field::new("maybe", DataType::Utf8, true),
        Field::new("has", DataType::Boolean, true),
        Field::new("starts", DataType::Boolean, true),
        Field::new("ends", DataType::Boolean, true),
        Field::new("trimmed", DataType::Utf8, true),
        Field::new("characters", DataType::Int64, true),
        Field::new("replaced", DataType::Utf8, true),
        Field::new("number_text", DataType::Utf8, true),
        Field::new("parsed_number", DataType::Int64, true),
    ]);
    StdArc::new(Schema::new(fields))
}

fn string_batch(row_count: usize) -> TypedBatch {
    let primary = StringArray::from_iter((0..row_count).map(|row| {
        if row % 5 == 0 {
            None
        } else {
            Some(format!("value-{row}"))
        }
    }));
    let fallback =
        StringArray::from_iter((0..row_count).map(|row| Some(format!("fallback-{row}"))));
    let text =
        StringArray::from_iter((0..row_count).map(|row| Some(format!(" prefix-{row}-suffix "))));
    let needle = StringArray::from_iter((0..row_count).map(|_| Some("-")));
    let prefix = StringArray::from_iter((0..row_count).map(|_| Some("prefix-")));
    let suffix = StringArray::from_iter((0..row_count).map(|_| Some("-suffix")));
    let number = Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row))));
    let numeric_text = StringArray::from_iter((0..row_count).map(|row| Some(row.to_string())));

    TypedBatch::try_new(
        string_schema(),
        vec![
            TypedArray::Utf8(primary),
            TypedArray::Utf8(fallback),
            TypedArray::Utf8(text),
            TypedArray::Utf8(needle),
            TypedArray::Utf8(prefix),
            TypedArray::Utf8(suffix),
            TypedArray::Int64(number),
            TypedArray::Utf8(numeric_text),
        ],
    )
    .expect("benchmark batch must build")
}

fn list_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new(
            "values",
            DataType::List(StdArc::new(Field::new("item", DataType::Int64, true))),
            true,
        ),
        Field::new("index", DataType::Int64, true),
    ]))
}

fn list_output_schema() -> StdArc<Schema> {
    let mut fields = list_schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.extend([
        Field::new("total", DataType::Int64, true),
        Field::new("first_value", DataType::Int64, true),
        Field::new("last_value", DataType::Int64, true),
        Field::new("nth_value", DataType::Int64, true),
        Field::new("value_count", DataType::Int64, true),
    ]);
    StdArc::new(Schema::new(fields))
}

fn list_batch(row_count: usize) -> TypedBatch {
    let values = ListArray::from_iter_primitive::<Int64Type, _, _>((0..row_count).map(|row| {
        (row % 7 != 0).then(|| {
            vec![
                Some(benchmark_row_i64(row)),
                Some(benchmark_row_i64(row) + 1),
                (row % 5 != 0).then_some(benchmark_row_i64(row) + 2),
                Some(benchmark_row_i64(row) + 3),
            ]
        })
    }));
    let index = Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row % 5))));

    TypedBatch::try_new(
        list_schema(),
        vec![
            TypedArray::Generic(StdArc::new(values)),
            TypedArray::Int64(index),
        ],
    )
    .expect("benchmark batch must build")
}

fn collection_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new(
            "values",
            DataType::List(StdArc::new(Field::new("item", DataType::Int64, false))),
            true,
        ),
        Field::new("index", DataType::Int64, true),
    ]))
}

fn collection_batch(row_count: usize) -> TypedBatch {
    let mut lengths = Vec::with_capacity(row_count);
    let mut validity = Vec::with_capacity(row_count);
    let mut children = Vec::new();
    for row in 0..row_count {
        let valid = row % 7 != 0;
        let length = if valid { row % 4 } else { 0 };
        lengths.push(length);
        validity.push(valid);
        for item in 0..length {
            children.push(benchmark_row_i64(row) + benchmark_row_i64(item));
        }
    }
    let field = StdArc::new(Field::new("item", DataType::Int64, false));
    let values = ListArray::try_new(
        field,
        OffsetBuffer::from_lengths(lengths),
        StdArc::new(Int64Array::from(children)),
        Some(NullBuffer::from(validity)),
    )
    .expect("benchmark list offsets and values must agree");
    let index = Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row % 4))));
    TypedBatch::try_new(
        collection_schema(),
        vec![
            TypedArray::Generic(StdArc::new(values)),
            TypedArray::Int64(index),
        ],
    )
    .expect("benchmark collection batch must build")
}

fn long_tail_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, true),
        Field::new("from_chars", DataType::Utf8, true),
        Field::new("to_chars", DataType::Utf8, true),
        Field::new("fill", DataType::Utf8, true),
        Field::new("delimiter", DataType::Utf8, true),
        Field::new("needle", DataType::Utf8, true),
        Field::new("count", DataType::Int64, true),
        Field::new("width", DataType::Int64, true),
        Field::new("start", DataType::Int64, true),
        Field::new("length", DataType::Int64, true),
        Field::new("integer", DataType::Int64, true),
        Field::new("numeric", DataType::Float64, true),
    ]))
}

fn long_tail_output_schema() -> StdArc<Schema> {
    let mut fields = long_tail_schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.extend([
        Field::new("translated", DataType::Utf8, true),
        Field::new("hexed", DataType::Utf8, true),
        Field::new("lefted", DataType::Utf8, true),
        Field::new("righted", DataType::Utf8, true),
        Field::new("padded", DataType::Utf8, true),
        Field::new("joined", DataType::Utf8, true),
        Field::new("piece", DataType::Utf8, true),
        Field::new("digest", DataType::Utf8, true),
        Field::new("titled", DataType::Utf8, true),
        Field::new("reversed", DataType::Utf8, true),
        Field::new("part", DataType::Utf8, true),
        Field::new("position", DataType::Int64, true),
        Field::new("cosine", DataType::Float64, true),
    ]);
    StdArc::new(Schema::new(fields))
}

fn long_tail_batch(row_count: usize) -> TypedBatch {
    let text =
        StringArray::from_iter((0..row_count).map(|row| Some(format!("alpha-{row}-beta-gamma"))));
    let from_chars = StringArray::from_iter((0..row_count).map(|_| Some("abg-")));
    let to_chars = StringArray::from_iter((0..row_count).map(|_| Some("ABG_")));
    let fill = StringArray::from_iter((0..row_count).map(|_| Some("xy")));
    let delimiter = StringArray::from_iter((0..row_count).map(|_| Some("-")));
    let needle = StringArray::from_iter((0..row_count).map(|_| Some("beta")));
    let count = Int64Array::from_iter((0..row_count).map(|_| Some(8)));
    let width = Int64Array::from_iter((0..row_count).map(|_| Some(32)));
    let start = Int64Array::from_iter((0..row_count).map(|_| Some(3)));
    let length = Int64Array::from_iter((0..row_count).map(|_| Some(12)));
    let integer = Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row) + 1)));
    let numeric =
        Float64Array::from_iter((0..row_count).map(|row| Some((row % 100).approx_into::<f64>())));

    TypedBatch::try_new(
        long_tail_schema(),
        vec![
            TypedArray::Utf8(text),
            TypedArray::Utf8(from_chars),
            TypedArray::Utf8(to_chars),
            TypedArray::Utf8(fill),
            TypedArray::Utf8(delimiter),
            TypedArray::Utf8(needle),
            TypedArray::Int64(count),
            TypedArray::Int64(width),
            TypedArray::Int64(start),
            TypedArray::Int64(length),
            TypedArray::Int64(integer),
            TypedArray::Float64(numeric),
        ],
    )
    .expect("long-tail benchmark batch must build")
}

/// The record shape the stateful processors work over. `tenant` and `sequence` use coprime
/// moduli so a correlation predicate reading both keeps the same match rate at every row count
/// in the sweep, and `payload` is the column no stateful program reads, so an explicit-only
/// output stays visibly narrower than its input.
fn stateful_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("sequence", DataType::Int64, true),
        Field::new("observed_at", DataType::Int64, true),
        Field::new("amount", DataType::Float64, true),
        Field::new("payload", DataType::Utf8, true),
    ]))
}

fn stateful_columns(row_count: usize) -> Vec<TypedArray> {
    let tenant =
        StringArray::from_iter((0..row_count).map(|row| Some(format!("tenant-{}", row % 4))));
    let region =
        StringArray::from_iter((0..row_count).map(|row| Some(format!("region-{}", row % 5))));
    let sequence =
        Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row % 3))));
    let observed_at = Int64Array::from_iter((0..row_count).map(|row| Some(benchmark_row_i64(row))));
    let amount = Float64Array::from_iter(
        (0..row_count).map(|row| Some((row % 97).approx_into::<f64>() + 0.5)),
    );
    let payload = StringArray::from_iter((0..row_count).map(|row| Some(format!("payload-{row}"))));

    vec![
        TypedArray::Utf8(tenant),
        TypedArray::Utf8(region),
        TypedArray::Int64(sequence),
        TypedArray::Int64(observed_at),
        TypedArray::Float64(amount),
        TypedArray::Utf8(payload),
    ]
}

/// The incoming side of a correlation. The runtime repeats the one arriving record across the
/// whole candidate batch, so every column here holds the same value in all rows. Its `tenant`
/// and `sequence` select one candidate pair in twelve, independent of the row count.
fn correlation_probe_columns(row_count: usize) -> Vec<TypedArray> {
    vec![
        TypedArray::Utf8(StringArray::from_iter(
            (0..row_count).map(|_| Some("tenant-2")),
        )),
        TypedArray::Utf8(StringArray::from_iter(
            (0..row_count).map(|_| Some("region-1")),
        )),
        TypedArray::Int64(Int64Array::from_iter((0..row_count).map(|_| Some(1)))),
        TypedArray::Int64(Int64Array::from_iter((0..row_count).map(|_| Some(0)))),
        TypedArray::Float64(Float64Array::from_iter((0..row_count).map(|_| Some(1.5)))),
        TypedArray::Utf8(StringArray::from_iter(
            (0..row_count).map(|_| Some("probe")),
        )),
    ]
}

/// The key columns the deduplicator writes for `DEDUPLICATE ON` and the reorderer for its
/// ordering key. Both compile the same explicit-only projection, so the sweep benches it once.
fn key_projection_output_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("key_0", DataType::Utf8, true),
        Field::new("key_1", DataType::Int64, true),
        Field::new("key_2", DataType::Utf8, true),
    ]))
}

/// One arriving record per row. The schema comes from the compiled program because the VM names
/// its input fields for the namespace they were bound to, and only the program knows that.
fn stateful_batch(program: &CompiledProgram, row_count: usize) -> TypedBatch {
    TypedBatch::try_new(program.input_schema.clone(), stateful_columns(row_count))
        .expect("stateful benchmark batch must build")
}

/// One column per window aggregate argument, written into the `window_input` namespace by the
/// program the window processor runs over every arriving batch.
fn window_demand_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("demand_0", DataType::Float64, true),
        Field::new("demand_1", DataType::Int64, true),
        Field::new("demand_2", DataType::Float64, true),
    ]))
}

/// The output a correlator constructs from a matched pair. It reads both sides and initializes
/// every field itself, so nothing passes through from either input.
fn correlation_output_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("sequence", DataType::Int64, true),
        Field::new("total", DataType::Float64, true),
        Field::new("lag", DataType::Int64, true),
    ]))
}

/// One row per candidate pair, holding the arriving record beside the retained record it is
/// compared against. Both correlator programs read this same paired shape.
fn correlation_batch(program: &CompiledProgram, row_count: usize) -> TypedBatch {
    let mut columns = correlation_probe_columns(row_count);
    columns.extend(stateful_columns(row_count));

    TypedBatch::try_new(program.input_schema.clone(), columns)
        .expect("correlation benchmark batch must build")
}

fn compile_arithmetic(options: CompileOptions) -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET total = input.left + input.right, quotient = (input.left + input.right) / \
         input.divisor, magnitude = abs(input.left - input.right) WHERE input.keep",
    )
    .expect("benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        arithmetic_output_schema(),
        [CompileBinding::writable("input", arithmetic_schema())],
        options,
    )
    .map(Arc::new)
    .expect("benchmark program must compile")
}

fn compile_float_arithmetic() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET total = input.left + input.right, difference = input.left - input.right, product = \
         input.left * input.right, quotient = input.left / input.divisor, remainder = input.left \
         % input.divisor",
    )
    .expect("benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        float_arithmetic_output_schema(),
        [CompileBinding::writable("input", float_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("benchmark program must compile")
}

fn compile_nullable_casts() -> Arc<CompiledProgram> {
    // The whole numbers of `divisor` convert to `I64`, so this measures the conversion kernels over
    // nullable columns; the conversion benchmarks measure rows that fail.
    let program = parse_program(
        "SET left_int = CAST::<I64>(input.divisor), right_f32 = CAST::<F32>(input.right)",
    )
    .expect("benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        nullable_cast_output_schema(),
        [CompileBinding::writable("input", float_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("benchmark program must compile")
}

fn compile_string(options: CompileOptions) -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET chosen = coalesce(input.primary, input.fallback), was_null = is_null(input.primary), \
         maybe = nullif(input.primary, input.fallback), has = contains(input.text, input.needle), \
         starts = starts_with(input.text, input.prefix), ends = ends_with(input.text, \
         input.suffix)",
    )
    .expect("benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        string_output_schema(),
        [CompileBinding::writable("input", string_schema())],
        options,
    )
    .map(Arc::new)
    .expect("benchmark program must compile")
}

fn compile_long_tail() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET translated = translate(input.text, input.from_chars, input.to_chars), hexed = \
         to_hex(input.integer), lefted = left(input.text, input.count), righted = \
         right(input.text, input.count), padded = lpad(input.text, input.width, input.fill), \
         joined = concat(input.text, input.fill, input.text), piece = substr(input.text, \
         input.start, input.length), digest = md5(input.text), titled = initcap(input.text), \
         reversed = reverse(input.text), part = split_part(input.text, input.delimiter, \
         input.count), position = strpos(input.text, input.needle), cosine = cos(input.numeric)",
    )
    .expect("long-tail benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        long_tail_output_schema(),
        [CompileBinding::writable("input", long_tail_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("long-tail benchmark program must compile")
}

/// Filters on a numeric comparison and writes text-case builtins, so the sweep also covers
/// the paths that evaluate row by row rather than through an Arrow kernel.
fn compile_numeric_compare() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET total = input.left + input.right, quotient = input.left / input.divisor, magnitude = \
         abs(input.left) WHERE input.left > input.divisor",
    )
    .expect("benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        arithmetic_output_schema(),
        [CompileBinding::writable("input", arithmetic_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("benchmark program must compile")
}

fn compile_text_transform() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET trimmed = trim(input.text), characters = length(input.text), replaced = \
         replace(input.text, input.needle, input.suffix), number_text = \
         CAST::<STRING>(input.number), parsed_number = PARSE::<I64>(input.numeric_text)",
    )
    .expect("benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        string_output_schema(),
        [CompileBinding::writable("input", string_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("benchmark program must compile")
}

fn compile_list() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET total = sum::<I64>(input.values), first_value = first(input.values), last_value = \
         last(input.values), nth_value = nth(input.values, input.index), value_count = \
         count(input.values)",
    )
    .expect("benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        list_output_schema(),
        [CompileBinding::writable("input", list_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("benchmark program must compile")
}

fn compile_fixed_collection() -> Arc<CompiledProgram> {
    let item = StdArc::new(Field::new("item", DataType::Int64, false));
    compile_numeric_program(
        "SET constructed = [input.index, input.index], product = dot([input.index, input.index], \
         [input.index, input.index])",
        list_schema(),
        &[
            ("constructed", DataType::FixedSizeList(item, 2)),
            ("product", DataType::Int64),
        ],
    )
}

fn compile_ragged_collection() -> Arc<CompiledProgram> {
    let item = StdArc::new(Field::new("item", DataType::Int64, false));
    compile_numeric_program(
        "SET ranged = list_range(input.values, 0, 2), member = contains(input.values, \
         input.index), shared = overlap(input.values, input.values), least = min(input.values), \
         average = mean::<F64>(input.values), distance_value = distance(input.values, \
         input.values)",
        collection_schema(),
        &[
            ("ranged", DataType::List(item)),
            ("member", DataType::Boolean),
            ("shared", DataType::Boolean),
            ("least", DataType::Int64),
            ("average", DataType::Float64),
            ("distance_value", DataType::Float64),
        ],
    )
}

/// The outputs of the literal-operand programs: each pairs a column with a constant operand.
fn literal_operand_output_schema() -> StdArc<Schema> {
    with_output_fields(
        &string_schema(),
        &[
            ("total", DataType::Int64),
            ("scaled", DataType::Int64),
            ("large", DataType::Boolean),
            ("has", DataType::Boolean),
            ("starts", DataType::Boolean),
            ("chosen", DataType::Utf8),
            ("tagged", DataType::Utf8),
            ("replaced", DataType::Utf8),
        ],
    )
}

/// Every operator and builtin below reads one constant operand: the arithmetic and comparison
/// operators, the Arrow string predicates, `coalesce`, `concat` and `replace`. Their cost is what
/// carrying a literal as one value, rather than as a column of copies, saves.
fn compile_literal_operands() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET total = input.number + 7, scaled = input.number * 3, large = input.number > 4096, \
         has = contains(input.text, 'prefix'), starts = starts_with(input.text, ' prefix'), \
         chosen = coalesce(input.primary, 'none'), tagged = concat(input.text, '-', 'tag'), \
         replaced = replace(input.text, '-', '_')",
    )
    .expect("literal operand benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        literal_operand_output_schema(),
        [CompileBinding::writable("input", string_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("literal operand benchmark program must compile")
}

fn regex_output_schema() -> StdArc<Schema> {
    with_output_fields(
        &regex_schema(),
        &[
            ("matched", DataType::Boolean),
            ("piece", DataType::Utf8),
            ("rewritten", DataType::Utf8),
        ],
    )
}

fn regex_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, true),
        Field::new("pattern", DataType::Utf8, true),
    ]))
}

/// Rows whose text carries a number and whose pattern column cycles through three patterns, so a
/// per-row pattern changes on every row and the call's cache answers each of them.
fn regex_batch(row_count: usize) -> TypedBatch {
    const PATTERNS: [&str; 3] = ["prefix-[0-9]+", "[0-9]+-suffix", "(prefix)-([0-9]+)"];
    let text =
        StringArray::from_iter((0..row_count).map(|row| Some(format!(" prefix-{row}-suffix "))));
    let pattern = StringArray::from_iter((0..row_count).map(|row| Some(PATTERNS[row % 3])));
    TypedBatch::try_new(
        regex_schema(),
        vec![TypedArray::Utf8(text), TypedArray::Utf8(pattern)],
    )
    .expect("regex benchmark batch must build")
}

/// Every pattern is a literal, so each is compiled once with the program and every batch reuses
/// it; the replacement expands capture groups.
fn compile_regex_constant_patterns() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET matched = regexp_like(input.text, 'prefix-[0-9]+'), piece = \
         regexp_substr(input.text, '[0-9]+'), rewritten = regexp_replace(input.text, \
         '(prefix)-([0-9]+)', '$2:$1')",
    )
    .expect("constant pattern benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        regex_output_schema(),
        [CompileBinding::writable("input", regex_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("constant pattern benchmark program must compile")
}

/// Every pattern is read from the batch, so each call resolves its rows through its bounded
/// pattern cache.
fn compile_regex_argument_patterns() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET matched = regexp_like(input.text, input.pattern), piece = regexp_substr(input.text, \
         input.pattern), rewritten = regexp_replace(input.text, input.pattern, '$0')",
    )
    .expect("argument pattern benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        regex_output_schema(),
        [CompileBinding::writable("input", regex_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("argument pattern benchmark program must compile")
}

fn compile_multi_pattern_search(constant: bool) -> Arc<CompiledProgram> {
    let expression = if constant {
        "contains_any(input.text, vec('needle7', 'absent'))"
    } else {
        "contains_any(input.text, vec(input.pattern, 'absent'))"
    };
    let source = format!("SET matched = {expression}");
    let program = parse_program(&source).assured("the benchmark expression is valid Plexus");
    let output = with_output_fields(&regex_schema(), &[("matched", DataType::Boolean)]);
    compile_program_with_options_for_bindings(
        &program,
        output,
        [CompileBinding::writable("input", regex_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .assured("the benchmark has a BOOL output for its search result")
}

fn multi_pattern_batch(cardinality: usize, text_length: usize) -> TypedBatch {
    let prefix = "x".repeat(text_length);
    let text = StringArray::from_iter((0..1_024).map(|_| Some(format!("{prefix}needle7"))));
    let pattern =
        StringArray::from_iter((0..1_024).map(|row| Some(format!("needle{}", row % cardinality))));
    TypedBatch::try_new(
        regex_schema(),
        vec![TypedArray::Utf8(text), TypedArray::Utf8(pattern)],
    )
    .assured("the benchmark columns match the two STRING fields")
}

fn string_search_benches(c: &mut Criterion) {
    let constant = compile_multi_pattern_search(true);
    let dynamic = compile_multi_pattern_search(false);
    let runtime = benchmark_runtime();
    let mut group = c.benchmark_group("string_search");
    group.throughput(Throughput::Elements(1_024));
    for text_length in [32, 1_024] {
        let batch = multi_pattern_batch(16, text_length);
        group.bench_with_input(
            BenchmarkId::new("constant_set", text_length),
            &batch,
            |b, batch| b.iter(|| runtime.execute(black_box(&constant), black_box(batch))),
        );
        for cardinality in [1, 16, 64] {
            let batch = multi_pattern_batch(cardinality, text_length);
            group.bench_with_input(
                BenchmarkId::new(format!("dynamic_{cardinality}"), text_length),
                &batch,
                |b, batch| b.iter(|| runtime.execute(black_box(&dynamic), black_box(batch))),
            );
        }
    }
    group.finish();
}

fn unoptimized_options() -> CompileOptions {
    CompileOptions {
        optimize_temp_registers: false,
        ..CompileOptions::default()
    }
}

/// Every stateful processor but the correlator predicate builds its output field by field
/// instead of passing input columns through by name.
fn explicit_only_options() -> CompileOptions {
    CompileOptions {
        output_mode: OutputMode::ExplicitOnly,
        ..CompileOptions::default()
    }
}

/// The projection a deduplicator compiles for `DEDUPLICATE ON`, and a reorderer for its ordering
/// key: a whole record in, only the key columns out, so most input columns are read and dropped
/// rather than carried.
fn compile_key_projection() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET key_0 = input.tenant, key_1 = input.sequence, key_2 = concat(input.tenant, \
         input.region)",
    )
    .expect("key projection benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        key_projection_output_schema(),
        [CompileBinding::writable("input", stateful_schema())],
        explicit_only_options(),
    )
    .map(Arc::new)
    .expect("key projection benchmark program must compile")
}

/// The program a window processor runs over every arriving batch to evaluate its aggregate
/// arguments. Aggregation itself is folded per window outside the VM; this is the per-batch part.
fn compile_window_aggregate_input() -> Arc<CompiledProgram> {
    let program = parse_program_with_namespaces(
        "SET demand_0 = input.amount, demand_1 = input.sequence, demand_2 = input.amount * 2.0",
        SemanticScopePolicy::read_write("input", "window_input"),
    )
    .expect("window aggregate input benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        window_demand_schema(),
        [
            CompileBinding::writeonly("window_input", window_demand_schema()),
            CompileBinding::readonly("input", stateful_schema()),
        ],
        explicit_only_options(),
    )
    .map(Arc::new)
    .expect("window aggregate input benchmark program must compile")
}

/// The key one correlator side constructs for every record of an arriving batch, read through
/// that side's own scope. An arrival then looks only at the records waiting under an equal key, so
/// this per-batch projection is the whole of the correlator's VM work before its pairs.
fn compile_correlate_key() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET output.tenant = left.tenant, output.sequence = left.sequence, output.reference = \
         lower(left.region)",
    )
    .expect("correlate key benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        correlation_key_schema(),
        [
            CompileBinding::readonly("left", stateful_schema()),
            CompileBinding::writeonly("output", correlation_key_schema()),
        ],
        explicit_only_options(),
    )
    .map(Arc::new)
    .expect("correlate key benchmark program must compile")
}

/// The fields of the key the correlate-key benchmark constructs.
fn correlation_key_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8, true),
        Field::new("sequence", DataType::Int64, true),
        Field::new("reference", DataType::Utf8, true),
    ]))
}

/// The set-only construction a correlator runs over the pairs its keys matched, reading both
/// sides through explicit `left` and `right` scopes.
fn compile_correlate_output() -> Arc<CompiledProgram> {
    let program = parse_program(
        "SET output.tenant = left.tenant, output.region = right.region, output.sequence = \
         left.sequence, output.total = left.amount + right.amount, output.lag = right.observed_at \
         - left.observed_at",
    )
    .expect("correlate output benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        correlation_output_schema(),
        [
            CompileBinding::readonly("left", stateful_schema()),
            CompileBinding::readonly("right", stateful_schema()),
            CompileBinding::writeonly("output", correlation_output_schema()),
        ],
        explicit_only_options(),
    )
    .map(Arc::new)
    .expect("correlate output benchmark program must compile")
}

/// Rows in a numeric kernel batch. The batch stays at the inline execution threshold, so a
/// measurement is the kernels themselves rather than the blocking-pool hop a larger batch takes.
const NUMERIC_KERNEL_ROWS: usize = VmInlineRowLimit::DEFAULT;

/// How many rows of a numeric kernel batch hold operands that make every checked operation in the
/// program fail, which is what separates the kernel's clean path from its error reporting.
#[derive(Debug, Clone, Copy)]
enum FailureDensity {
    None,
    /// One row in 256.
    Sparse,
    /// Every other row.
    Dense,
}

impl FailureDensity {
    const ALL: [Self; 3] = [Self::None, Self::Sparse, Self::Dense];

    fn label(self) -> &'static str {
        match self {
            Self::None => "no_failures",
            Self::Sparse => "sparse_failures",
            Self::Dense => "dense_failures",
        }
    }

    fn fails(self, row: usize) -> bool {
        match self {
            Self::None => false,
            Self::Sparse => row % 256 == 255,
            Self::Dense => row % 2 == 1,
        }
    }
}

/// How many rows of a numeric kernel batch are null in every operand column.
#[derive(Debug, Clone, Copy)]
enum NullDensity {
    None,
    /// One row in sixteen.
    Sparse,
    /// Every other row.
    Half,
    /// Nine rows in ten.
    Most,
}

impl NullDensity {
    const ALL: [Self; 4] = [Self::None, Self::Sparse, Self::Half, Self::Most];

    fn label(self) -> &'static str {
        match self {
            Self::None => "no_nulls",
            Self::Sparse => "sparse_nulls",
            Self::Half => "half_nulls",
            Self::Most => "most_nulls",
        }
    }

    fn is_null(self, row: usize) -> bool {
        match self {
            Self::None => false,
            Self::Sparse => row % 16 == 15,
            Self::Half => row % 2 == 1,
            Self::Most => !row.is_multiple_of(10),
        }
    }
}

fn with_output_fields(input: &StdArc<Schema>, outputs: &[(&str, DataType)]) -> StdArc<Schema> {
    let mut fields = input
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    for (name, data_type) in outputs {
        fields.push(Field::new(*name, data_type.clone(), true));
    }
    StdArc::new(Schema::new(fields))
}

fn compile_numeric_program(
    source: &str,
    input: StdArc<Schema>,
    outputs: &[(&str, DataType)],
) -> Arc<CompiledProgram> {
    let program = parse_program(source).expect("numeric kernel benchmark program must parse");
    compile_program_with_options_for_bindings(
        &program,
        with_output_fields(&input, outputs),
        [CompileBinding::writable("input", input)],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("numeric kernel benchmark program must compile")
}

fn numeric_arithmetic_schema(data_type: &DataType) -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("left", data_type.clone(), true),
        Field::new("right", data_type.clone(), true),
        Field::new("divisor", data_type.clone(), true),
    ]))
}

const NUMERIC_ARITHMETIC_SOURCE: &str = "SET sum = input.left + input.right, difference = \
                                         input.left - input.right, product = input.left * \
                                         input.right, quotient = input.left / input.divisor, \
                                         remainder = input.left % input.divisor";

fn numeric_arithmetic_outputs(data_type: &DataType) -> [(&'static str, DataType); 5] {
    [
        ("sum", data_type.clone()),
        ("difference", data_type.clone()),
        ("product", data_type.clone()),
        ("quotient", data_type.clone()),
        ("remainder", data_type.clone()),
    ]
}

/// The operators the arithmetic program computes without dividing. A division by a column is a
/// scalar `idiv` per lane, which dominates the full program, so this program measures the sums,
/// differences and products alone over the same batches.
const ADD_SUB_MUL_SOURCE: &str = "SET sum = input.left + input.right, difference = input.left - \
                                  input.right, product = input.left * input.right";

fn add_sub_mul_outputs(data_type: &DataType) -> [(&'static str, DataType); 3] {
    [
        ("sum", data_type.clone()),
        ("difference", data_type.clone()),
        ("product", data_type.clone()),
    ]
}

/// A failing row pairs the maximum value with a negative operand, which overflows the difference
/// and the product, and divides by zero, which fails the quotient and the remainder. No pair of
/// operands overflows both a sum and a difference, so the sum of a failing row succeeds.
fn i64_arithmetic_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    let left = Int64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            i64::MAX
        } else {
            benchmark_row_i64(row % 1_000) - 500
        }
    }));
    let right = Int64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            -2
        } else {
            benchmark_row_i64(row % 17) - 8
        }
    }));
    let divisor = Int64Array::from_iter_values(rows.map(|row| {
        if failures.fails(row) {
            0
        } else {
            benchmark_row_i64(row % 13) + 1
        }
    }));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Int64(left),
            TypedArray::Int64(right),
            TypedArray::Int64(divisor),
        ],
    )
    .expect("i64 arithmetic benchmark batch must build")
}

fn benchmark_row_i32(row: usize) -> i32 {
    i32::try_from(row).assured("benchmark row counts are fixed below i32::MAX")
}

fn i32_arithmetic_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    let left = Int32Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            i32::MAX
        } else {
            benchmark_row_i32(row % 1_000) - 500
        }
    }));
    let right = Int32Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            -2
        } else {
            benchmark_row_i32(row % 17) - 8
        }
    }));
    let divisor = Int32Array::from_iter_values(rows.map(|row| {
        if failures.fails(row) {
            0
        } else {
            benchmark_row_i32(row % 13) + 1
        }
    }));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Int32(left),
            TypedArray::Int32(right),
            TypedArray::Int32(divisor),
        ],
    )
    .expect("i32 arithmetic benchmark batch must build")
}

fn benchmark_row_i16(row: usize) -> i16 {
    i16::try_from(row).assured("benchmark rows are reduced below 1,000 before the conversion")
}

/// The operands [`i32_arithmetic_batch`] holds, at 16 bits: every product of a row that does not
/// fail stays within ±4,000.
fn i16_arithmetic_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    let left = Int16Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            i16::MAX
        } else {
            benchmark_row_i16(row % 1_000) - 500
        }
    }));
    let right = Int16Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            -2
        } else {
            benchmark_row_i16(row % 17) - 8
        }
    }));
    let divisor = Int16Array::from_iter_values(rows.map(|row| {
        if failures.fails(row) {
            0
        } else {
            benchmark_row_i16(row % 13) + 1
        }
    }));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Int16(left),
            TypedArray::Int16(right),
            TypedArray::Int16(divisor),
        ],
    )
    .expect("i16 arithmetic benchmark batch must build")
}

fn benchmark_row_f64(row: usize) -> f64 {
    row.approx_into()
}

/// A failing row adds and multiplies the maximum finite value by itself and divides by zero, so
/// every floating-point operation but the difference produces a non-finite result.
fn f64_arithmetic_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    let left = Float64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            f64::MAX
        } else {
            benchmark_row_f64(row % 1_000) - 499.5
        }
    }));
    let right = Float64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            f64::MAX
        } else {
            benchmark_row_f64(row % 17) * 0.25 + 1.5
        }
    }));
    let divisor = Float64Array::from_iter_values(rows.map(|row| {
        if failures.fails(row) {
            0.0
        } else {
            benchmark_row_f64(row % 13) + 0.5
        }
    }));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Float64(left),
            TypedArray::Float64(right),
            TypedArray::Float64(divisor),
        ],
    )
    .expect("f64 arithmetic benchmark batch must build")
}

fn comparison_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("int_left", DataType::Int64, true),
        Field::new("int_right", DataType::Int64, true),
        Field::new("float_left", DataType::Float64, true),
        Field::new("float_right", DataType::Float64, true),
    ]))
}

const COMPARISON_SOURCE: &str =
    "SET int_less = input.int_left < input.int_right, int_equal = input.int_left = \
     input.int_right, float_less = input.float_left < input.float_right, float_equal = \
     input.float_left = input.float_right, float_at_least = input.float_left >= input.float_right";

fn comparison_outputs() -> [(&'static str, DataType); 5] {
    [
        ("int_less", DataType::Boolean),
        ("int_equal", DataType::Boolean),
        ("float_less", DataType::Boolean),
        ("float_equal", DataType::Boolean),
        ("float_at_least", DataType::Boolean),
    ]
}

/// Every eighth float lane compares NaN, and every tenth is null, so the IEEE comparison and null
/// propagation are both on the measured path.
fn comparison_batch(program: &CompiledProgram) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    let int_left =
        Int64Array::from_iter_values(rows.clone().map(|row| benchmark_row_i64(row % 97)));
    let int_right =
        Int64Array::from_iter_values(rows.clone().map(|row| benchmark_row_i64(row % 89)));
    let float_left = Float64Array::from_iter(rows.clone().map(|row| {
        if row % 10 == 9 {
            None
        } else if row % 8 == 7 {
            Some(f64::NAN)
        } else {
            Some(benchmark_row_f64(row % 97))
        }
    }));
    let float_right = Float64Array::from_iter_values(rows.map(|row| benchmark_row_f64(row % 89)));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Int64(int_left),
            TypedArray::Int64(int_right),
            TypedArray::Float64(float_left),
            TypedArray::Float64(float_right),
        ],
    )
    .expect("comparison benchmark batch must build")
}

fn numeric_unary_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("int_value", DataType::Int64, true),
        Field::new("float_value", DataType::Float64, true),
        Field::new("positive", DataType::Float64, true),
    ]))
}

const NUMERIC_UNARY_SOURCE: &str =
    "SET negated = -input.int_value, magnitude = abs(input.int_value), float_negated = \
     -input.float_value, float_magnitude = abs(input.float_value), ceiling = \
     ceil(input.float_value), floored = floor(input.float_value), rounded = \
     round(input.float_value), root = sqrt(input.positive)";

fn numeric_unary_outputs() -> [(&'static str, DataType); 8] {
    [
        ("negated", DataType::Int64),
        ("magnitude", DataType::Int64),
        ("float_negated", DataType::Float64),
        ("float_magnitude", DataType::Float64),
        ("ceiling", DataType::Float64),
        ("floored", DataType::Float64),
        ("rounded", DataType::Float64),
        ("root", DataType::Float64),
    ]
}

/// A failing row holds the minimum integer, which has no negation or absolute value, an infinity,
/// which no rounding function maps to a finite value, and a negative square root operand.
fn numeric_unary_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    let int_value = Int64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            i64::MIN
        } else {
            benchmark_row_i64(row % 1_000) - 500
        }
    }));
    let float_value = Float64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            f64::INFINITY
        } else {
            benchmark_row_f64(row % 1_000) * 0.37 - 185.0
        }
    }));
    let positive = Float64Array::from_iter_values(rows.map(|row| {
        if failures.fails(row) {
            -1.0
        } else {
            benchmark_row_f64(row % 1_000) + 0.5
        }
    }));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Int64(int_value),
            TypedArray::Float64(float_value),
            TypedArray::Float64(positive),
        ],
    )
    .expect("numeric unary benchmark batch must build")
}

fn transcendental_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("angle", DataType::Float64, true),
        Field::new("positive", DataType::Float64, true),
        Field::new("base", DataType::Float64, true),
        Field::new("unit", DataType::Float64, true),
        Field::new("count", DataType::Int64, true),
    ]))
}

const TRANSCENDENTAL_SOURCE: &str =
    "SET exponential = exp(input.angle), natural = ln(input.positive), decimal = \
     log(input.positive), based = log(input.base, input.positive), power = pow(input.base, \
     input.angle), cosine = cos(input.angle), tangent = tan(input.angle), arc_cosine = \
     acos(input.unit), arc_sine = asin(input.unit), arc_tangent = atan(input.angle), count_root = \
     sqrt(input.count)";

fn transcendental_outputs() -> [(&'static str, DataType); 11] {
    [
        ("exponential", DataType::Float64),
        ("natural", DataType::Float64),
        ("decimal", DataType::Float64),
        ("based", DataType::Float64),
        ("power", DataType::Float64),
        ("cosine", DataType::Float64),
        ("tangent", DataType::Float64),
        ("arc_cosine", DataType::Float64),
        ("arc_sine", DataType::Float64),
        ("arc_tangent", DataType::Float64),
        ("count_root", DataType::Float64),
    ]
}

/// Every operand stays inside its function's domain, so the batch measures evaluation and null
/// propagation without error reporting.
fn transcendental_batch(program: &CompiledProgram, nulls: NullDensity) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    let angle = Float64Array::from_iter(
        rows.clone()
            .map(|row| (!nulls.is_null(row)).then(|| benchmark_row_f64(row % 400) * 0.05 - 10.0)),
    );
    let positive = Float64Array::from_iter(
        rows.clone()
            .map(|row| (!nulls.is_null(row)).then(|| benchmark_row_f64(row % 1_000) * 3.5 + 0.25)),
    );
    let base = Float64Array::from_iter(
        rows.clone()
            .map(|row| (!nulls.is_null(row)).then(|| benchmark_row_f64(row % 7) + 2.0)),
    );
    let unit =
        Float64Array::from_iter(rows.clone().map(|row| {
            (!nulls.is_null(row)).then(|| benchmark_row_f64(row % 2_001) * 0.001 - 1.0)
        }));
    let count = Int64Array::from_iter(
        rows.map(|row| (!nulls.is_null(row)).then(|| benchmark_row_i64(row) * 31)),
    );
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Float64(angle),
            TypedArray::Float64(positive),
            TypedArray::Float64(base),
            TypedArray::Float64(unit),
            TypedArray::Int64(count),
        ],
    )
    .expect("transcendental benchmark batch must build")
}

fn float_function_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("value", DataType::Float64, true),
        Field::new("digits", DataType::Int8, true),
        Field::new("y", DataType::Float64, true),
        Field::new("x", DataType::Float64, true),
    ]))
}

const FLOAT_CLASSIFICATION_SOURCE: &str =
    "SET not_a_number = is_nan(input.value), finite = is_finite(input.value), infinite = \
     is_infinite(input.value), signed = sign(input.value), truncated = trunc(input.value)";

fn float_classification_outputs() -> [(&'static str, DataType); 5] {
    [
        ("not_a_number", DataType::Boolean),
        ("finite", DataType::Boolean),
        ("infinite", DataType::Boolean),
        ("signed", DataType::Float64),
        ("truncated", DataType::Float64),
    ]
}

const PRECISION_ROUNDING_SOURCE: &str = "SET cents = round(input.value, 2), hundreds = \
                                         round(input.value, -2), per_row = round(input.value, \
                                         input.digits)";

fn precision_rounding_outputs() -> [(&'static str, DataType); 3] {
    [
        ("cents", DataType::Float64),
        ("hundreds", DataType::Float64),
        ("per_row", DataType::Float64),
    ]
}

const ANGLE_AND_LOGARITHM_SOURCE: &str = "SET sine = sin(input.value), heading = atan2(input.y, \
                                          input.x), octaves = log2(input.x), in_radians = \
                                          radians(input.value), in_degrees = degrees(input.y)";

fn angle_and_logarithm_outputs() -> [(&'static str, DataType); 5] {
    [
        ("sine", DataType::Float64),
        ("heading", DataType::Float64),
        ("octaves", DataType::Float64),
        ("in_radians", DataType::Float64),
        ("in_degrees", DataType::Float64),
    ]
}

/// A failing row holds NaN, which has no sign, truncation, rounding, sine or radians, and a
/// negative `x`, which has no base-2 logarithm.
fn float_function_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    let value = Float64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            f64::NAN
        } else {
            benchmark_row_f64(row % 1_000) * 0.37 - 185.005
        }
    }));
    let digits = Int8Array::from_iter_values(
        rows.clone()
            .map(|row| i8::try_from(row % 5).assured("a remainder of 5 fits an i8") - 2),
    );
    let y =
        Float64Array::from_iter_values(rows.clone().map(|row| benchmark_row_f64(row % 17) - 8.0));
    let x = Float64Array::from_iter_values(rows.map(|row| {
        if failures.fails(row) {
            -1.0
        } else {
            benchmark_row_f64(row % 13) + 0.5
        }
    }));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Float64(value),
            TypedArray::Int8(digits),
            TypedArray::Float64(y),
            TypedArray::Float64(x),
        ],
    )
    .expect("float function benchmark batch must build")
}

fn integer_bit_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("flags", DataType::UInt32, true),
        Field::new("mask", DataType::UInt32, true),
        Field::new("value", DataType::Int64, true),
        Field::new("count", DataType::Int64, true),
    ]))
}

const INTEGER_BIT_SOURCE: &str = "SET masked = bitwise_and(input.flags, input.mask), merged = \
                                  bitwise_or(input.flags, input.mask), toggled = \
                                  bitwise_xor(input.flags, input.mask), inverted = \
                                  bitwise_not(input.flags), ones = bit_count(input.flags)";

fn integer_bit_outputs() -> [(&'static str, DataType); 5] {
    [
        ("masked", DataType::UInt32),
        ("merged", DataType::UInt32),
        ("toggled", DataType::UInt32),
        ("inverted", DataType::UInt32),
        ("ones", DataType::Int64),
    ]
}

const INTEGER_SHIFT_SOURCE: &str = "SET doubled = shift_left(input.value, input.count), halved = \
                                    shift_right(input.value, input.count), tens = \
                                    round(input.value, -1)";

fn integer_shift_outputs() -> [(&'static str, DataType); 3] {
    [
        ("doubled", DataType::Int64),
        ("halved", DataType::Int64),
        ("tens", DataType::Int64),
    ]
}

/// A failing row shifts the maximum value by a negative count, which fails both shifts, and rounds
/// it to a multiple of ten, which overflows.
fn integer_bit_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..NUMERIC_KERNEL_ROWS;
    // Rows stay below 2^11, so each product stays below 2^43 and scatters the low 32 bits.
    let flags = UInt32Array::from_iter_values(rows.clone().map(|row| {
        u32::try_from(row * 2_654_435_761 % 4_294_967_296).assured("a remainder of 2^32 fits a u32")
    }));
    let mask = UInt32Array::from_iter_values(rows.clone().map(|row| {
        u32::try_from(row * 40_503 % 4_294_967_296).assured("a remainder of 2^32 fits a u32")
    }));
    let value = Int64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            i64::MAX
        } else {
            benchmark_row_i64(row % 1_000) - 500
        }
    }));
    let count = Int64Array::from_iter_values(rows.map(|row| {
        if failures.fails(row) {
            -1
        } else {
            benchmark_row_i64(row % 8)
        }
    }));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::UInt32(flags),
            TypedArray::UInt32(mask),
            TypedArray::Int64(value),
            TypedArray::Int64(count),
        ],
    )
    .expect("integer bit benchmark batch must build")
}

/// Numeric operators and builtins over one inline batch. Arithmetic and unary programs vary how
/// many rows fail, which exercises error reporting, and the transcendental program varies how many
/// rows are null, which is what separates evaluating every lane from evaluating only valid ones.
fn numeric_kernel_benches(c: &mut Criterion) {
    let i64_arithmetic_compiled = compile_numeric_program(
        NUMERIC_ARITHMETIC_SOURCE,
        numeric_arithmetic_schema(&DataType::Int64),
        &numeric_arithmetic_outputs(&DataType::Int64),
    );
    let i32_arithmetic_compiled = compile_numeric_program(
        NUMERIC_ARITHMETIC_SOURCE,
        numeric_arithmetic_schema(&DataType::Int32),
        &numeric_arithmetic_outputs(&DataType::Int32),
    );
    let i16_arithmetic_compiled = compile_numeric_program(
        NUMERIC_ARITHMETIC_SOURCE,
        numeric_arithmetic_schema(&DataType::Int16),
        &numeric_arithmetic_outputs(&DataType::Int16),
    );
    let i64_add_sub_mul_compiled = compile_numeric_program(
        ADD_SUB_MUL_SOURCE,
        numeric_arithmetic_schema(&DataType::Int64),
        &add_sub_mul_outputs(&DataType::Int64),
    );
    let i32_add_sub_mul_compiled = compile_numeric_program(
        ADD_SUB_MUL_SOURCE,
        numeric_arithmetic_schema(&DataType::Int32),
        &add_sub_mul_outputs(&DataType::Int32),
    );
    let i16_add_sub_mul_compiled = compile_numeric_program(
        ADD_SUB_MUL_SOURCE,
        numeric_arithmetic_schema(&DataType::Int16),
        &add_sub_mul_outputs(&DataType::Int16),
    );
    let f64_arithmetic_compiled = compile_numeric_program(
        NUMERIC_ARITHMETIC_SOURCE,
        numeric_arithmetic_schema(&DataType::Float64),
        &numeric_arithmetic_outputs(&DataType::Float64),
    );
    let comparison_compiled = compile_numeric_program(
        COMPARISON_SOURCE,
        comparison_schema(),
        &comparison_outputs(),
    );
    let numeric_unary_compiled = compile_numeric_program(
        NUMERIC_UNARY_SOURCE,
        numeric_unary_schema(),
        &numeric_unary_outputs(),
    );
    let transcendental_compiled = compile_numeric_program(
        TRANSCENDENTAL_SOURCE,
        transcendental_schema(),
        &transcendental_outputs(),
    );
    let float_classification_compiled = compile_numeric_program(
        FLOAT_CLASSIFICATION_SOURCE,
        float_function_schema(),
        &float_classification_outputs(),
    );
    let precision_rounding_compiled = compile_numeric_program(
        PRECISION_ROUNDING_SOURCE,
        float_function_schema(),
        &precision_rounding_outputs(),
    );
    let angle_and_logarithm_compiled = compile_numeric_program(
        ANGLE_AND_LOGARITHM_SOURCE,
        float_function_schema(),
        &angle_and_logarithm_outputs(),
    );
    let integer_bit_compiled = compile_numeric_program(
        INTEGER_BIT_SOURCE,
        integer_bit_schema(),
        &integer_bit_outputs(),
    );
    let integer_shift_compiled = compile_numeric_program(
        INTEGER_SHIFT_SOURCE,
        integer_bit_schema(),
        &integer_shift_outputs(),
    );
    let runtime = benchmark_runtime();

    let mut group = c.benchmark_group("numeric_kernels");
    group.throughput(Throughput::Elements(NUMERIC_KERNEL_ROWS.arch_into()));
    struct ConstantDivisionCase {
        name: &'static str,
        data_type: DataType,
        source: &'static str,
        batch: fn(&CompiledProgram, FailureDensity) -> TypedBatch,
    }
    let constant_cases = [
        ConstantDivisionCase {
            name: "i16_constant_division",
            data_type: DataType::Int16,
            source: "SET quotient = input.left / CAST::<I16>(7), remainder = input.left % \
                     CAST::<I16>(7)",
            batch: i16_arithmetic_batch,
        },
        ConstantDivisionCase {
            name: "i32_constant_division",
            data_type: DataType::Int32,
            source: "SET quotient = input.left / CAST::<I32>(7), remainder = input.left % \
                     CAST::<I32>(7)",
            batch: i32_arithmetic_batch,
        },
        ConstantDivisionCase {
            name: "i64_constant_division",
            data_type: DataType::Int64,
            source: "SET quotient = input.left / 7, remainder = input.left % 7",
            batch: i64_arithmetic_batch,
        },
    ];
    for case in constant_cases {
        let program = compile_numeric_program(
            case.source,
            numeric_arithmetic_schema(&case.data_type),
            &[
                ("quotient", case.data_type.clone()),
                ("remainder", case.data_type),
            ],
        );
        let batch = (case.batch)(&program, FailureDensity::None);
        group.bench_with_input(
            BenchmarkId::new(case.name, "no_failures"),
            &batch,
            |b, batch| b.iter(|| runtime.execute(black_box(&program), black_box(batch))),
        );
    }
    for failures in FailureDensity::ALL {
        let batch = i64_arithmetic_batch(&i64_arithmetic_compiled, failures);
        group.bench_with_input(
            BenchmarkId::new("i64_arithmetic", failures.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&i64_arithmetic_compiled), black_box(batch)))
            },
        );
        let batch = i32_arithmetic_batch(&i32_arithmetic_compiled, failures);
        group.bench_with_input(
            BenchmarkId::new("i32_arithmetic", failures.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&i32_arithmetic_compiled), black_box(batch)))
            },
        );
        let batch = i16_arithmetic_batch(&i16_arithmetic_compiled, failures);
        group.bench_with_input(
            BenchmarkId::new("i16_arithmetic", failures.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&i16_arithmetic_compiled), black_box(batch)))
            },
        );
        let batch = i64_arithmetic_batch(&i64_add_sub_mul_compiled, failures);
        group.bench_with_input(
            BenchmarkId::new("i64_add_sub_mul", failures.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&i64_add_sub_mul_compiled), black_box(batch)))
            },
        );
        let batch = i32_arithmetic_batch(&i32_add_sub_mul_compiled, failures);
        group.bench_with_input(
            BenchmarkId::new("i32_add_sub_mul", failures.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&i32_add_sub_mul_compiled), black_box(batch)))
            },
        );
        let batch = i16_arithmetic_batch(&i16_add_sub_mul_compiled, failures);
        group.bench_with_input(
            BenchmarkId::new("i16_add_sub_mul", failures.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&i16_add_sub_mul_compiled), black_box(batch)))
            },
        );
        let batch = f64_arithmetic_batch(&f64_arithmetic_compiled, failures);
        group.bench_with_input(
            BenchmarkId::new("f64_arithmetic", failures.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&f64_arithmetic_compiled), black_box(batch)))
            },
        );
        let batch = numeric_unary_batch(&numeric_unary_compiled, failures);
        group.bench_with_input(
            BenchmarkId::new("numeric_unary", failures.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&numeric_unary_compiled), black_box(batch)))
            },
        );
        for (label, compiled) in [
            ("float_classification", &float_classification_compiled),
            ("precision_rounding", &precision_rounding_compiled),
            ("angle_and_logarithm", &angle_and_logarithm_compiled),
        ] {
            let batch = float_function_batch(compiled, failures);
            group.bench_with_input(
                BenchmarkId::new(label, failures.label()),
                &batch,
                |b, batch| b.iter(|| runtime.execute(black_box(compiled), black_box(batch))),
            );
        }
        for (label, compiled) in [
            ("integer_bits", &integer_bit_compiled),
            ("integer_shifts", &integer_shift_compiled),
        ] {
            let batch = integer_bit_batch(compiled, failures);
            group.bench_with_input(
                BenchmarkId::new(label, failures.label()),
                &batch,
                |b, batch| b.iter(|| runtime.execute(black_box(compiled), black_box(batch))),
            );
        }
    }
    let batch = comparison_batch(&comparison_compiled);
    group.bench_with_input(
        BenchmarkId::new("comparison", "nan_and_nulls"),
        &batch,
        |b, batch| b.iter(|| runtime.execute(black_box(&comparison_compiled), black_box(batch))),
    );
    for nulls in NullDensity::ALL {
        let batch = transcendental_batch(&transcendental_compiled, nulls);
        group.bench_with_input(
            BenchmarkId::new("transcendental", nulls.label()),
            &batch,
            |b, batch| {
                b.iter(|| runtime.execute(black_box(&transcendental_compiled), black_box(batch)))
            },
        );
    }
    group.finish();
}

/// Rows in a datetime kernel batch, which stays at the inline execution threshold like a numeric
/// kernel batch.
const DATETIME_KERNEL_ROWS: usize = VmInlineRowLimit::DEFAULT;

fn datetime_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("occurred_at", datetime_type(), true),
        Field::new("origin", datetime_type(), true),
        Field::new("amount", DataType::Int64, true),
        Field::new("epoch_ms", DataType::Int64, true),
    ]))
}

fn datetime_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into()))
}

/// A datetime program measured on its own: its benchmark name, its source, and the type of every
/// field it sets. Each program holds one builtin family, so a measurement is that family's kernels.
struct DatetimeProgram {
    name: &'static str,
    source: &'static str,
    outputs: Vec<(&'static str, DataType)>,
}

fn datetime_programs() -> [DatetimeProgram; 5] {
    [
        DatetimeProgram {
            name: "date_part_time_of_day",
            source: "SET hour = date_part('hour', input.occurred_at), millisecond = \
                     date_part('millisecond', input.occurred_at)",
            outputs: vec![("hour", DataType::Int64), ("millisecond", DataType::Int64)],
        },
        DatetimeProgram {
            name: "date_part_calendar",
            source: "SET year = date_part('year', input.occurred_at), day_of_year = \
                     date_part('day_of_year', input.occurred_at), iso_week = \
                     date_part('iso_week', input.occurred_at)",
            outputs: vec![
                ("year", DataType::Int64),
                ("day_of_year", DataType::Int64),
                ("iso_week", DataType::Int64),
            ],
        },
        DatetimeProgram {
            name: "truncate_and_bin",
            source: "SET minute_start = date_trunc('minute', input.occurred_at), week_start = \
                     date_trunc('week', input.occurred_at), quarter_hour = date_bin('minute', 15, \
                     input.occurred_at, input.origin)",
            outputs: vec![
                ("minute_start", datetime_type()),
                ("week_start", datetime_type()),
                ("quarter_hour", datetime_type()),
            ],
        },
        DatetimeProgram {
            name: "add_and_diff",
            source: "SET shifted = date_add('millisecond', input.amount, input.occurred_at), \
                     elapsed = date_diff('second', input.origin, input.occurred_at)",
            outputs: vec![("shifted", datetime_type()), ("elapsed", DataType::Int64)],
        },
        DatetimeProgram {
            name: "unix_conversion",
            source: "SET unix_ms = to_unix('millisecond', input.occurred_at), restored = \
                     from_unix('millisecond', input.epoch_ms)",
            outputs: vec![("unix_ms", DataType::Int64), ("restored", datetime_type())],
        },
    ]
}

/// Instants spread from 1938 to 2038, so extraction crosses years and the epoch. A failing row adds
/// the largest millisecond amount, whose instant lies past the DATETIME range.
fn datetime_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..DATETIME_KERNEL_ROWS;
    let occurred_at = TimestampNanosecondArray::from_iter_values(
        rows.clone()
            .map(|row| benchmark_row_i64(row) * 3_083_000_000_000_017 - 1_000_000_000_000_000_000),
    )
    .with_timezone_utc();
    let origin =
        TimestampNanosecondArray::from_value(946_685_220_000_000_000, DATETIME_KERNEL_ROWS)
            .with_timezone_utc();
    let amount = Int64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            i64::MAX
        } else {
            benchmark_row_i64(row % 2_001) - 1_000
        }
    }));
    let epoch_ms = Int64Array::from_iter_values(
        occurred_at
            .values()
            .iter()
            .map(|nanoseconds| nanoseconds / 1_000_000),
    );
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Datetime(occurred_at),
            TypedArray::Datetime(origin),
            TypedArray::Int64(amount),
            TypedArray::Int64(epoch_ms),
        ],
    )
    .expect("datetime benchmark batch must build")
}

/// Datetime builtins over one inline batch. Every family runs without failures, and addition also
/// runs with failing rows, which exercises its range check and error reporting.
fn datetime_kernel_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let mut group = c.benchmark_group("datetime_kernels");
    group.throughput(Throughput::Elements(DATETIME_KERNEL_ROWS.arch_into()));
    for program in datetime_programs() {
        let compiled = compile_numeric_program(program.source, datetime_schema(), &program.outputs);
        let densities: &[FailureDensity] = if program.name == "add_and_diff" {
            &FailureDensity::ALL
        } else {
            &[FailureDensity::None]
        };
        for failures in densities {
            let batch = datetime_batch(&compiled, *failures);
            group.bench_with_input(
                BenchmarkId::new(program.name, failures.label()),
                &batch,
                |b, batch| b.iter(|| runtime.execute(black_box(&compiled), black_box(batch))),
            );
        }
    }
    group.finish();
}

/// Rows in a duration kernel batch, which stays at the inline execution threshold like a numeric
/// kernel batch.
const DURATION_KERNEL_ROWS: usize = VmInlineRowLimit::DEFAULT;

fn duration_type() -> DataType {
    DataType::Duration(TimeUnit::Nanosecond)
}

fn duration_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("wait", duration_type(), true),
        Field::new("backoff", duration_type(), true),
        Field::new("started", datetime_type(), true),
        Field::new("finished", datetime_type(), true),
        Field::new("count", DataType::Int64, true),
    ]))
}

/// The duration operators and conversions, one family per program, so a measurement is that
/// family's kernels.
fn duration_programs() -> [DatetimeProgram; 5] {
    [
        DatetimeProgram {
            name: "sum_and_difference",
            source: "SET total = input.wait + input.backoff, spare = input.backoff - input.wait",
            outputs: vec![("total", duration_type()), ("spare", duration_type())],
        },
        DatetimeProgram {
            name: "negation",
            source: "SET reversed = -input.wait",
            outputs: vec![("reversed", duration_type())],
        },
        DatetimeProgram {
            name: "move_and_measure_instants",
            source: "SET later = input.started + input.backoff, earlier = input.started - \
                     input.backoff, took = input.finished - input.started",
            outputs: vec![
                ("later", datetime_type()),
                ("earlier", datetime_type()),
                ("took", duration_type()),
            ],
        },
        DatetimeProgram {
            name: "whole_units",
            source: "SET floor = duration_floor('second', input.wait), ceil = \
                     duration_ceil('millisecond', input.wait), round = duration_round('minute', \
                     input.wait)",
            outputs: vec![
                ("floor", DataType::Int64),
                ("ceil", DataType::Int64),
                ("round", DataType::Int64),
            ],
        },
        DatetimeProgram {
            name: "to_duration",
            source: "SET length = to_duration('millisecond', input.count)",
            outputs: vec![("length", duration_type())],
        },
    ]
}

/// Durations of about eleven days either side of zero, instants spread from 1938 to 2038 that
/// finish up to a second after they start, and counts of a thousand units either side of zero. A
/// failing row holds the longest duration and the largest count, whose sum and duration leave the
/// DURATION range.
fn duration_batch(program: &CompiledProgram, failures: FailureDensity) -> TypedBatch {
    let rows = 0..DURATION_KERNEL_ROWS;
    let wait = DurationNanosecondArray::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            i64::MAX
        } else {
            benchmark_row_i64(row) * 1_000_000_007 - 500_000_000_000
        }
    }));
    let backoff = DurationNanosecondArray::from_iter_values(
        rows.clone()
            .map(|row| (benchmark_row_i64(row % 97) + 1) * 10_000_000),
    );
    let started = TimestampNanosecondArray::from_iter_values(
        rows.clone()
            .map(|row| benchmark_row_i64(row) * 3_083_000_000_000_017 - 1_000_000_000_000_000_000),
    )
    .with_timezone_utc();
    let finished = TimestampNanosecondArray::from_iter_values(
        rows.clone()
            .zip(started.values().iter())
            .map(|(row, started)| started + benchmark_row_i64(row % 1_000) * 1_000_000),
    )
    .with_timezone_utc();
    let count = Int64Array::from_iter_values(rows.map(|row| {
        if failures.fails(row) {
            i64::MAX
        } else {
            benchmark_row_i64(row % 2_001) - 1_000
        }
    }));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Duration(wait),
            TypedArray::Duration(backoff),
            TypedArray::Datetime(started),
            TypedArray::Datetime(finished),
            TypedArray::Int64(count),
        ],
    )
    .expect("duration benchmark batch must build")
}

/// Duration operators and conversions over one inline batch. Every family runs without failures,
/// and the sum and the conversion from a count also run with failing rows, which exercises their
/// range checks and error reporting.
fn duration_kernel_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let mut group = c.benchmark_group("duration_kernels");
    group.throughput(Throughput::Elements(DURATION_KERNEL_ROWS.arch_into()));
    for program in duration_programs() {
        let compiled = compile_numeric_program(program.source, duration_schema(), &program.outputs);
        let densities: &[FailureDensity] =
            if program.name == "sum_and_difference" || program.name == "to_duration" {
                &FailureDensity::ALL
            } else {
                &[FailureDensity::None]
            };
        for failures in densities {
            let batch = duration_batch(&compiled, *failures);
            group.bench_with_input(
                BenchmarkId::new(program.name, failures.label()),
                &batch,
                |b, batch| b.iter(|| runtime.execute(black_box(&compiled), black_box(batch))),
            );
        }
    }
    group.finish();
}

/// A calendar, time zone or format program measured on its own, over instants from 1938 to 2038
/// and their texts.
struct CalendarProgram {
    name: &'static str,
    source: &'static str,
    outputs: Vec<(&'static str, DataType)>,
    /// How the `text` operand writes each instant.
    texts: CalendarTexts,
}

/// The texts a calendar benchmark batch reads.
#[derive(Clone, Copy)]
enum CalendarTexts {
    /// RFC 3339 with nanoseconds and a numeric offset, `2024-07-04T12:30:00.123456789+00:00`.
    OffsetTimestamps,
    /// Local wall-clock time in New York without an offset, `2024-07-04 08:30:00`.
    NewYorkWallClock,
}

fn calendar_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("occurred_at", datetime_type(), true),
        Field::new("origin", datetime_type(), true),
        Field::new("amount", DataType::Int64, true),
        Field::new("text", DataType::Utf8, true),
    ]))
}

fn calendar_programs() -> [CalendarProgram; 9] {
    [
        CalendarProgram {
            name: "zoned_date_parts",
            source: "SET hour = date_part('hour', input.occurred_at, 'America/New_York'), \
                     day_of_year = date_part('day_of_year', input.occurred_at, 'America/New_York')",
            outputs: vec![("hour", DataType::Int64), ("day_of_year", DataType::Int64)],
            texts: CalendarTexts::OffsetTimestamps,
        },
        CalendarProgram {
            name: "offset_truncation",
            source: "SET hour_start = date_trunc('hour', input.occurred_at, '+05:30'), day_start \
                     = date_trunc('day', input.occurred_at, '+05:30')",
            outputs: vec![
                ("hour_start", datetime_type()),
                ("day_start", datetime_type()),
            ],
            texts: CalendarTexts::OffsetTimestamps,
        },
        CalendarProgram {
            name: "zoned_truncation",
            source: "SET day_start = date_trunc('day', input.occurred_at, 'America/New_York'), \
                     month_start = date_trunc('month', input.occurred_at, 'America/New_York')",
            outputs: vec![
                ("day_start", datetime_type()),
                ("month_start", datetime_type()),
            ],
            texts: CalendarTexts::OffsetTimestamps,
        },
        CalendarProgram {
            name: "calendar_add_and_diff",
            source: "SET renewed = date_add('month', input.amount, input.occurred_at), months = \
                     date_diff('month', input.origin, input.occurred_at)",
            outputs: vec![("renewed", datetime_type()), ("months", DataType::Int64)],
            texts: CalendarTexts::OffsetTimestamps,
        },
        CalendarProgram {
            name: "zoned_add_and_diff",
            source: "SET next_day = date_add('day', input.amount, input.occurred_at, \
                     'America/New_York'), days = date_diff('day', input.origin, \
                     input.occurred_at, 'America/New_York')",
            outputs: vec![("next_day", datetime_type()), ("days", DataType::Int64)],
            texts: CalendarTexts::OffsetTimestamps,
        },
        CalendarProgram {
            name: "format_fixed_width",
            source: "SET text_out = format_datetime('%Y-%m-%dT%H:%M:%S.%f%:z', input.occurred_at)",
            outputs: vec![("text_out", DataType::Utf8)],
            texts: CalendarTexts::OffsetTimestamps,
        },
        CalendarProgram {
            name: "format_zoned_names",
            source: "SET text_out = format_datetime('%a %d %b %Y %H:%M:%S%.f %Z', \
                     input.occurred_at, 'America/New_York')",
            outputs: vec![("text_out", DataType::Utf8)],
            texts: CalendarTexts::OffsetTimestamps,
        },
        CalendarProgram {
            name: "parse_offset",
            source: "SET parsed = parse_datetime('%Y-%m-%dT%H:%M:%S%.f%:z', input.text)",
            outputs: vec![("parsed", datetime_type())],
            texts: CalendarTexts::OffsetTimestamps,
        },
        CalendarProgram {
            name: "parse_zoned_wall_clock",
            source: "SET parsed = parse_datetime('%F %T', input.text, 'America/New_York', \
                     'compatible')",
            outputs: vec![("parsed", datetime_type())],
            texts: CalendarTexts::NewYorkWallClock,
        },
    ]
}

/// Instants spread from 1938 to 2038 with their texts. A failing row adds more months than the
/// DATETIME range holds, and its text does not match the format.
fn calendar_batch(
    program: &CompiledProgram,
    texts: CalendarTexts,
    failures: FailureDensity,
) -> TypedBatch {
    let rows = 0..DATETIME_KERNEL_ROWS;
    let occurred_at = TimestampNanosecondArray::from_iter_values(
        rows.clone()
            .map(|row| benchmark_row_i64(row) * 3_083_000_000_000_017 - 1_000_000_000_000_000_000),
    )
    .with_timezone_utc();
    let origin =
        TimestampNanosecondArray::from_value(946_685_220_000_000_000, DATETIME_KERNEL_ROWS)
            .with_timezone_utc();
    let amount = Int64Array::from_iter_values(rows.clone().map(|row| {
        if failures.fails(row) {
            i64::MAX
        } else {
            benchmark_row_i64(row % 25) - 12
        }
    }));
    let new_york_standard_offset =
        chrono::FixedOffset::west_opt(5 * 3_600).expect("five hours west of UTC is a valid offset");
    let text = StringArray::from_iter_values(occurred_at.values().iter().enumerate().map(
        |(row, nanoseconds)| {
            if failures.fails(row) {
                return "not a timestamp".to_string();
            }
            let instant = chrono::DateTime::from_timestamp_nanos(*nanoseconds);
            match texts {
                CalendarTexts::OffsetTimestamps => {
                    instant.format("%Y-%m-%dT%H:%M:%S%.9f%:z").to_string()
                }
                CalendarTexts::NewYorkWallClock => instant
                    .with_timezone(&new_york_standard_offset)
                    .format("%Y-%m-%d %H:%M:%S")
                    .to_string(),
            }
        },
    ));
    TypedBatch::try_new(
        program.input_schema.clone(),
        vec![
            TypedArray::Datetime(occurred_at),
            TypedArray::Datetime(origin),
            TypedArray::Int64(amount),
            TypedArray::Utf8(text),
        ],
    )
    .expect("calendar benchmark batch must build")
}

/// Calendar, time zone and format builtins over one inline batch. Every family runs without
/// failures, and calendar arithmetic and parsing also run with failing rows, which exercises their
/// range checks and error reporting.
fn calendar_kernel_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let mut group = c.benchmark_group("calendar_kernels");
    group.throughput(Throughput::Elements(DATETIME_KERNEL_ROWS.arch_into()));
    for program in calendar_programs() {
        let compiled = compile_numeric_program(program.source, calendar_schema(), &program.outputs);
        let densities: &[FailureDensity] = match program.name {
            "calendar_add_and_diff" | "parse_offset" => &FailureDensity::ALL,
            _ => &[FailureDensity::None],
        };
        for failures in densities {
            let batch = calendar_batch(&compiled, program.texts, *failures);
            group.bench_with_input(
                BenchmarkId::new(program.name, failures.label()),
                &batch,
                |b, batch| b.iter(|| runtime.execute(black_box(&compiled), black_box(batch))),
            );
        }
    }
    group.finish();
}

/// Rows in every membership benchmark batch. It stays at the inline limit so no batch pays the
/// executor hop.
const MEMBERSHIP_KERNEL_ROWS: usize = VmInlineRowLimit::DEFAULT;

/// Set sizes on both sides of `SMALL_SET_CAPACITY`, where a set stops comparing a value with each
/// element and looks it up by key instead.
const MEMBERSHIP_SET_SIZES: [usize; 5] = [4, SMALL_SET_CAPACITY, SMALL_SET_CAPACITY + 1, 64, 1_024];

fn membership_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("code", DataType::Int64, true),
        Field::new("label", DataType::Utf8, true),
        Field::new("reading", DataType::Float64, true),
        Field::new("low", DataType::Float64, true),
        Field::new("high", DataType::Float64, true),
    ]))
}

/// Codes and labels cycle through the smallest set twice over, so every set holds about half of the
/// rows; one row in ten is null, and readings straddle their bounds.
fn membership_batch() -> TypedBatch {
    let rows = 0..MEMBERSHIP_KERNEL_ROWS;
    let code = Int64Array::from_iter(rows.clone().map(|row| {
        if row % 10 == 9 {
            return None;
        }
        Some(benchmark_row_i64(row % 8))
    }));
    let label = StringArray::from_iter(rows.clone().map(|row| {
        if row % 10 == 9 {
            return None;
        }
        Some(format!("label-{}", row % 8))
    }));
    let reading =
        Float64Array::from_iter(rows.clone().map(|row| Some(benchmark_row_f64(row % 50))));
    let low = Float64Array::from_iter(rows.clone().map(|row| Some(benchmark_row_f64(row % 20))));
    let high = Float64Array::from_iter(rows.map(|row| Some(benchmark_row_f64(row % 40))));
    TypedBatch::try_new(
        membership_schema(),
        vec![
            TypedArray::Int64(code),
            TypedArray::Utf8(label),
            TypedArray::Float64(reading),
            TypedArray::Float64(low),
            TypedArray::Float64(high),
        ],
    )
    .expect("membership benchmark batch must build")
}

/// `IN` over sets of each size, and the range, distinctness and extremum operations over the same
/// batch.
fn membership_kernel_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let batch = membership_batch();
    let mut group = c.benchmark_group("membership_kernels");
    group.throughput(Throughput::Elements(MEMBERSHIP_KERNEL_ROWS.arch_into()));
    for size in MEMBERSHIP_SET_SIZES {
        let codes = (0..size)
            .map(|code| code.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let labels = (0..size)
            .map(|code| format!("'label-{code}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let programs = [
            ("in_i64", format!("SET hit = input.code IN ({codes})")),
            ("in_utf8", format!("SET hit = input.label IN ({labels})")),
        ];
        for (name, source) in programs {
            let compiled = compile_numeric_program(
                &source,
                membership_schema(),
                &[("hit", DataType::Boolean)],
            );
            group.bench_with_input(BenchmarkId::new(name, size), &batch, |b, batch| {
                b.iter(|| runtime.execute(black_box(&compiled), black_box(batch)))
            });
        }
    }
    let operations = [
        (
            "between_f64",
            "SET hit = input.reading BETWEEN input.low AND input.high",
            DataType::Boolean,
        ),
        (
            "distinct_utf8",
            "SET hit = input.label IS DISTINCT FROM 'label-3'",
            DataType::Boolean,
        ),
        (
            "greatest_f64",
            "SET hit = greatest(input.reading, input.low, input.high)",
            DataType::Float64,
        ),
        (
            "clamp_f64",
            "SET hit = clamp(input.reading, 10.0, 40.0)",
            DataType::Float64,
        ),
    ];
    for (name, source, output_type) in operations {
        let compiled =
            compile_numeric_program(source, membership_schema(), &[("hit", output_type)]);
        group.bench_with_input(BenchmarkId::new(name, "columns"), &batch, |b, batch| {
            b.iter(|| runtime.execute(black_box(&compiled), black_box(batch)))
        });
    }
    group.finish();
}

/// Rows in every network benchmark batch. It stays at the inline limit so no batch pays the
/// executor hop.
const NETWORK_KERNEL_ROWS: usize = VmInlineRowLimit::DEFAULT;

fn network_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("address_text", DataType::Utf8, true),
        Field::new("address", DataType::Binary, true),
        Field::new("network", DataType::Utf8, true),
        Field::new("url", DataType::Utf8, true),
    ]))
}

/// The text of the address one benchmark row holds: three rows in four hold IPv4 addresses, half
/// of them inside `10.0.0.0/8` and half outside it, and the fourth holds an IPv6 address.
fn benchmark_address_text(row: usize) -> String {
    let low = row % 256;
    if row % 4 == 3 {
        return format!("2001:db8::{row:x}");
    }
    if row.is_multiple_of(2) {
        return format!("10.{}.{}.{low}", (row / 256) % 256, row % 7);
    }
    format!("192.0.2.{low}")
}

/// Every row holds its address as text and already parsed into octets, and names one of two
/// networks in runs of 64 rows. Each URL has a host, a path, a fragment and a query that carries
/// the searched name after two other parameters.
fn network_batch() -> TypedBatch {
    let texts = (0..NETWORK_KERNEL_ROWS)
        .map(benchmark_address_text)
        .collect::<Vec<_>>();
    let mut octets = Vec::with_capacity(texts.len());
    for text in &texts {
        let address = text
            .parse::<IpAddr>()
            .expect("every benchmark address text is an address");
        let bytes = match address {
            IpAddr::V4(address) => address.octets().to_vec(),
            IpAddr::V6(address) => address.octets().to_vec(),
        };
        octets.push(bytes);
    }
    let networks = (0..NETWORK_KERNEL_ROWS).map(|row| {
        if (row / 64).is_multiple_of(2) {
            "10.0.0.0/8"
        } else {
            "2001:db8::/32"
        }
    });
    let urls = (0..NETWORK_KERNEL_ROWS).map(|row| {
        format!(
            "https://host-{}.example.com/catalog/items/{row}?utm_source=mail&tag=a&q=term+{row}#top",
            row % 16
        )
    });
    TypedBatch::try_new(
        network_schema(),
        vec![
            TypedArray::Utf8(StringArray::from_iter_values(texts.iter())),
            TypedArray::Binary(BinaryArray::from_iter_values(octets.iter())),
            TypedArray::Utf8(StringArray::from_iter_values(networks)),
            TypedArray::Utf8(StringArray::from_iter_values(urls)),
        ],
    )
    .expect("network benchmark batch must build")
}

/// Parsing address text against masking and testing addresses already parsed into octets, and
/// reading URL components, over one batch.
///
/// `parse_text` and `parse_then_contain` pay for reading text; `contain_typed`,
/// `contain_row_network`, `truncate_typed` and `format_typed` start from the typed `BYTES`
/// column, so the difference is what parsing once and reusing the typed address saves.
fn network_kernel_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let batch = network_batch();
    let mut group = c.benchmark_group("network_kernels");
    group.throughput(Throughput::Elements(NETWORK_KERNEL_ROWS.arch_into()));
    let programs = [
        (
            "parse_text",
            "SET out = ip_from_string(input.address_text)",
            DataType::Binary,
        ),
        (
            "contain_typed",
            "SET out = ip_in_network(input.address, '10.0.0.0/8')",
            DataType::Boolean,
        ),
        (
            "parse_then_contain",
            "SET out = ip_in_network(ip_from_string(input.address_text), '10.0.0.0/8')",
            DataType::Boolean,
        ),
        (
            "contain_row_network",
            "SET out = ip_in_network(input.address, input.network)",
            DataType::Boolean,
        ),
        (
            "truncate_typed",
            "SET out = ip_trunc(input.address, 24)",
            DataType::Binary,
        ),
        (
            "format_typed",
            "SET out = ip_to_string(input.address)",
            DataType::Utf8,
        ),
        ("url_host", "SET out = url_host(input.url)", DataType::Utf8),
        (
            "url_query_value",
            "SET out = url_query_value(input.url, 'q')",
            DataType::Utf8,
        ),
    ];
    for (name, source, output_type) in programs {
        let compiled = compile_numeric_program(source, network_schema(), &[("out", output_type)]);
        group.bench_with_input(BenchmarkId::new(name, "columns"), &batch, |b, batch| {
            b.iter(|| runtime.execute(black_box(&compiled), black_box(batch)))
        });
    }
    group.finish();
}

/// Rows in every JSON extraction benchmark batch. It stays at the inline limit so no batch pays
/// the executor hop.
const JSON_EXTRACTION_ROWS: usize = VmInlineRowLimit::DEFAULT;

/// Four columns holding the same documents, so a program reading one field from each parses every
/// document four times while a program reading four fields from one column parses it once.
fn json_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("doc", DataType::Utf8, true),
        Field::new("doc_b", DataType::Utf8, true),
        Field::new("doc_c", DataType::Utf8, true),
        Field::new("doc_d", DataType::Utf8, true),
    ]))
}

/// An order event of about 400 bytes with a nested customer, a list of tags and a list of line
/// items, whose values vary by row.
fn benchmark_json_document(row: usize) -> String {
    format!(
        r#"{{"id":"evt-{row}","customer":{{"id":{row},"name":"Customer \"{row}\"","tier":"gold"}},"amount":{}.25,"currency":"EUR","paid":{},"tags":["web","mobile","promo-{}"],"items":[{{"sku":"A-{row}","qty":1,"price":9.5}},{{"sku":"B-{row}","qty":3,"price":1.25}}],"note":null,"shipping":{{"country":"DE","express":false}}}}"#,
        row % 997,
        row.is_multiple_of(2),
        row % 13
    )
}

fn json_batch() -> TypedBatch {
    let documents = (0..JSON_EXTRACTION_ROWS)
        .map(benchmark_json_document)
        .collect::<Vec<_>>();
    let column = || TypedArray::Utf8(StringArray::from_iter_values(documents.iter()));
    TypedBatch::try_new(json_schema(), vec![column(), column(), column(), column()])
        .expect("JSON benchmark batch must build")
}

/// Reading typed fields from embedded JSON documents.
///
/// `four_fields_one_column` and `four_fields_four_columns` make the same four extractions; the
/// first reads them all from one column, so each document is parsed once, and the second reads one
/// from each of four identical columns, so each document is parsed four times. The difference is
/// what sharing one parse among the extractions of a column saves.
fn json_extraction_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let batch = json_batch();
    let mut group = c.benchmark_group("json_extraction");
    group.throughput(Throughput::Elements(JSON_EXTRACTION_ROWS.arch_into()));
    let four_fields: [(&str, DataType); 4] = [
        ("customer_id", DataType::Int64),
        ("amount", DataType::Float64),
        ("paid", DataType::Boolean),
        ("country", DataType::Utf8),
    ];
    let tags_type = DataType::List(StdArc::new(Field::new("item", DataType::Utf8, false)));
    /// One benchmarked program and the fields it writes.
    struct JsonProgram {
        name: &'static str,
        source: &'static str,
        outputs: Vec<(&'static str, DataType)>,
    }
    let programs = [
        JsonProgram {
            name: "one_field",
            source: "SET customer_id = JSON_VALUE::<I64>(input.doc, '$.customer.id')",
            outputs: vec![("customer_id", DataType::Int64)],
        },
        JsonProgram {
            name: "four_fields_one_column",
            source: "SET customer_id = JSON_VALUE::<I64>(input.doc, '$.customer.id'), amount = \
                     JSON_VALUE::<F64>(input.doc, '$.amount'), paid = \
                     JSON_VALUE::<BOOL>(input.doc, '$.paid'), country = \
                     JSON_VALUE::<STRING>(input.doc, '$.shipping.country')",
            outputs: four_fields.to_vec(),
        },
        JsonProgram {
            name: "four_fields_four_columns",
            source: "SET customer_id = JSON_VALUE::<I64>(input.doc, '$.customer.id'), amount = \
                     JSON_VALUE::<F64>(input.doc_b, '$.amount'), paid = \
                     JSON_VALUE::<BOOL>(input.doc_c, '$.paid'), country = \
                     JSON_VALUE::<STRING>(input.doc_d, '$.shipping.country')",
            outputs: four_fields.to_vec(),
        },
        JsonProgram {
            name: "string_vector",
            source: "SET tags = JSON_VALUE::<VEC<STRING>>(input.doc, '$.tags')",
            outputs: vec![("tags", tags_type)],
        },
    ];
    for program in programs {
        let compiled = compile_numeric_program(program.source, json_schema(), &program.outputs);
        group.bench_with_input(
            BenchmarkId::new(program.name, "columns"),
            &batch,
            |b, batch| b.iter(|| runtime.execute(black_box(&compiled), black_box(batch))),
        );
    }
    group.finish();
}

/// How many rows of a batch a conditional arm selects.
#[derive(Debug, Clone, Copy)]
enum Selectivity {
    /// No row, so the arm's work is skipped outright.
    None,
    /// One row in a hundred.
    Sparse,
    /// One row in ten.
    Tenth,
    /// Every other row.
    Half,
    /// Every row, so the arm runs over the batch as written.
    All,
}

impl Selectivity {
    const ALL: [Self; 5] = [Self::None, Self::Sparse, Self::Tenth, Self::Half, Self::All];

    fn label(self) -> &'static str {
        match self {
            Self::None => "selects_none",
            Self::Sparse => "selects_1_in_100",
            Self::Tenth => "selects_1_in_10",
            Self::Half => "selects_half",
            Self::All => "selects_all",
        }
    }

    fn selects(self, row: usize) -> bool {
        match self {
            Self::None => false,
            Self::Sparse => row.is_multiple_of(100),
            Self::Tenth => row.is_multiple_of(10),
            Self::Half => row.is_multiple_of(2),
            Self::All => true,
        }
    }
}

/// A program with one conditional arm whose kernel runs over the rows `input.selected` names.
struct ConditionalProgram {
    name: &'static str,
    source: &'static str,
    output: (&'static str, DataType),
}

/// One arm per kernel cost class: pattern matching and text parsing, whether it reports a failure
/// or yields null for one, are narrowed to the selected rows, integer arithmetic runs over the
/// batch, and a transcendental function is narrowed.
const CONDITIONAL_PROGRAMS: [ConditionalProgram; 5] = [
    ConditionalProgram {
        name: "regex_arm",
        source: "SET matched = CASE WHEN input.selected THEN regexp_like(input.text, \
                 '^prefix-[0-9]+-suffix$') ELSE false END",
        output: ("matched", DataType::Boolean),
    },
    ConditionalProgram {
        name: "parse_arm",
        source: "SET parsed = CASE WHEN input.selected THEN (PARSE::<I64>(input.number_text)) \
                 ELSE 0 END",
        output: ("parsed", DataType::Int64),
    },
    ConditionalProgram {
        name: "tolerant_parse_arm",
        source: "SET parsed = CASE WHEN input.selected THEN TRY_PARSE::<I64>(input.number_text) \
                 ELSE 0 END",
        output: ("parsed", DataType::Int64),
    },
    ConditionalProgram {
        name: "arithmetic_arm",
        source: "SET total = CASE WHEN input.selected THEN input.left * input.right + input.left \
                 ELSE 0 END",
        output: ("total", DataType::Int64),
    },
    ConditionalProgram {
        name: "transcendental_arm",
        source: "SET grown = CASE WHEN input.selected THEN exp(input.exponent) ELSE 0.0 END",
        output: ("grown", DataType::Float64),
    },
];

fn conditional_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("selected", DataType::Boolean, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("number_text", DataType::Utf8, false),
        Field::new("left", DataType::Int64, false),
        Field::new("right", DataType::Int64, false),
        Field::new("exponent", DataType::Float64, false),
    ]))
}

fn conditional_batch(row_count: usize, selectivity: Selectivity) -> TypedBatch {
    let selected =
        BooleanArray::from_iter((0..row_count).map(|row| Some(selectivity.selects(row))));
    let text =
        StringArray::from_iter_values((0..row_count).map(|row| format!("prefix-{row}-suffix")));
    let number_text = StringArray::from_iter_values((0..row_count).map(|row| row.to_string()));
    let left = Int64Array::from_iter_values((0..row_count).map(benchmark_row_i64));
    let right =
        Int64Array::from_iter_values((0..row_count).map(|row| benchmark_row_i64(row % 7) + 1));
    let exponent = Float64Array::from_iter_values((0..row_count).map(|row| {
        let tenths: f64 = (row % 50).approx_into();
        tenths / 10.0
    }));
    TypedBatch::try_new(
        conditional_schema(),
        vec![
            TypedArray::Boolean(selected),
            TypedArray::Utf8(text),
            TypedArray::Utf8(number_text),
            TypedArray::Int64(left),
            TypedArray::Int64(right),
            TypedArray::Float64(exponent),
        ],
    )
    .expect("conditional benchmark batch must build")
}

fn compile_conditional(program: &ConditionalProgram) -> Arc<CompiledProgram> {
    let parsed = parse_program(program.source).expect("conditional benchmark program must parse");
    let output_schema =
        with_output_fields(&conditional_schema(), std::slice::from_ref(&program.output));
    compile_program_with_options_for_bindings(
        &parsed,
        output_schema,
        [CompileBinding::writable("input", conditional_schema())],
        CompileOptions::default(),
    )
    .map(Arc::new)
    .expect("conditional benchmark program must compile")
}

/// Sweeps how many rows a conditional arm selects, for arms of different kernel cost. An arm
/// narrowed to the rows it selects should cost in proportion to those rows, an arm no row selects
/// should cost almost nothing, and an arm over a vectorized kernel should stay flat.
///
/// The batch is the largest the VM executes inline, so no hop to the executor's workers blurs what
/// the arm itself costs; the batch-size sweep above covers the hop.
fn conditional_arm_benches(c: &mut Criterion) {
    const ROWS: usize = VmInlineRowLimit::DEFAULT;

    let runtime = benchmark_runtime();
    let mut group = c.benchmark_group("conditional_arm");
    group.throughput(Throughput::Elements(ROWS.arch_into()));
    for program in &CONDITIONAL_PROGRAMS {
        let compiled = compile_conditional(program);
        for selectivity in Selectivity::ALL {
            let batch = conditional_batch(ROWS, selectivity);
            group.bench_with_input(
                BenchmarkId::new(program.name, selectivity.label()),
                &selectivity,
                |b, _| b.iter(|| runtime.execute(black_box(&compiled), black_box(&batch))),
            );
        }
    }
    group.finish();
}

fn benchmark_runtime() -> BenchmarkRuntime {
    BenchmarkRuntime {
        runtime: nervix_primitives::runtime::Builder::new_current_thread()
            .build()
            .expect("benchmark runtime must build"),
        executor: Executor::default(),
    }
}

fn execute_benches(c: &mut Criterion) {
    let arithmetic_compiled = compile_arithmetic(CompileOptions::default());
    let arithmetic_unoptimized = compile_arithmetic(unoptimized_options());
    let arithmetic_batch = arithmetic_batch(8_192);

    let string_compiled = compile_string(CompileOptions::default());
    let string_unoptimized = compile_string(unoptimized_options());
    let string_batch = string_batch(8_192);
    let long_tail_compiled = compile_long_tail();
    let long_tail_batch = long_tail_batch(8_192);
    let literal_operands_compiled = compile_literal_operands();
    let regex_constant_compiled = compile_regex_constant_patterns();
    let regex_argument_compiled = compile_regex_argument_patterns();
    let regex_batch = regex_batch(8_192);
    let runtime = benchmark_runtime();

    let mut group = c.benchmark_group("execute_program");
    group.bench_function("arithmetic_filter_optimized_8192", |b| {
        b.iter(|| {
            runtime.execute(
                black_box(&arithmetic_compiled),
                black_box(&arithmetic_batch),
            )
        })
    });
    group.bench_function("arithmetic_filter_unoptimized_8192", |b| {
        b.iter(|| {
            runtime.execute(
                black_box(&arithmetic_unoptimized),
                black_box(&arithmetic_batch),
            )
        })
    });
    group.bench_function("string_builtins_optimized_8192", |b| {
        b.iter(|| runtime.execute(black_box(&string_compiled), black_box(&string_batch)))
    });
    group.bench_function("string_builtins_unoptimized_8192", |b| {
        b.iter(|| runtime.execute(black_box(&string_unoptimized), black_box(&string_batch)))
    });
    group.bench_function("long_tail_builtins_8192", |b| {
        b.iter(|| runtime.execute(black_box(&long_tail_compiled), black_box(&long_tail_batch)))
    });
    group.bench_function("literal_operands_8192", |b| {
        b.iter(|| {
            runtime.execute(
                black_box(&literal_operands_compiled),
                black_box(&string_batch),
            )
        })
    });
    group.bench_function("regex_constant_patterns_8192", |b| {
        b.iter(|| runtime.execute(black_box(&regex_constant_compiled), black_box(&regex_batch)))
    });
    group.bench_function("regex_argument_patterns_8192", |b| {
        b.iter(|| runtime.execute(black_box(&regex_argument_compiled), black_box(&regex_batch)))
    });
    group.finish();
}

/// Sweeps batch size for the same programs so throughput is reported per row instead of
/// per batch. This is what shows whether feeding the VM larger batches keeps paying.
///
/// The sweep covers the stateful processors through the program shapes they compile, because
/// what the VM sees from a deduplicator, reorderer, window processor or correlator is a program
/// over a batch like any other. Their batches are drawn differently: a key projection and a
/// window aggregate input run over each arriving batch, while both correlator programs run over
/// a batch of candidate pairs whose size follows the retained correlation window. Generator
/// routes and window closes are excluded because they execute one row per invocation whatever
/// the arrival rate, so no batch size applies to them.
fn batch_size_sweep_benches(c: &mut Criterion) {
    let arithmetic_compiled = compile_arithmetic(CompileOptions::default());
    let string_compiled = compile_string(CompileOptions::default());
    let numeric_compare_compiled = compile_numeric_compare();
    let float_arithmetic_compiled = compile_float_arithmetic();
    let nullable_casts_compiled = compile_nullable_casts();
    let text_transform_compiled = compile_text_transform();
    let list_compiled = compile_list();
    let fixed_collection_compiled = compile_fixed_collection();
    let ragged_collection_compiled = compile_ragged_collection();
    let key_projection_compiled = compile_key_projection();
    let window_aggregate_input_compiled = compile_window_aggregate_input();
    let correlate_key_compiled = compile_correlate_key();
    let correlate_output_compiled = compile_correlate_output();
    let literal_operands_compiled = compile_literal_operands();
    let regex_constant_compiled = compile_regex_constant_patterns();
    let regex_argument_compiled = compile_regex_argument_patterns();
    let runtime = benchmark_runtime();

    let mut group = c.benchmark_group("execute_program_batch_size");
    for rows in SWEEP_ROW_COUNTS {
        group.throughput(Throughput::Elements(rows.arch_into()));

        let batch = arithmetic_batch(rows);
        group.bench_with_input(
            BenchmarkId::new("arithmetic_filter", rows),
            &rows,
            |b, _| b.iter(|| runtime.execute(black_box(&arithmetic_compiled), black_box(&batch))),
        );
        group.bench_with_input(BenchmarkId::new("numeric_compare", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&numeric_compare_compiled), black_box(&batch)))
        });

        let batch = float_batch(rows);
        group.bench_with_input(BenchmarkId::new("float_arithmetic", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&float_arithmetic_compiled), black_box(&batch)))
        });
        group.bench_with_input(
            BenchmarkId::new("nullable_kernel_casts", rows),
            &rows,
            |b, _| {
                b.iter(|| runtime.execute(black_box(&nullable_casts_compiled), black_box(&batch)))
            },
        );

        let batch = string_batch(rows);
        group.bench_with_input(BenchmarkId::new("string_builtins", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&string_compiled), black_box(&batch)))
        });
        group.bench_with_input(BenchmarkId::new("text_transform", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&text_transform_compiled), black_box(&batch)))
        });
        group.bench_with_input(BenchmarkId::new("literal_operands", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&literal_operands_compiled), black_box(&batch)))
        });

        let batch = regex_batch(rows);
        group.bench_with_input(
            BenchmarkId::new("regex_constant_patterns", rows),
            &rows,
            |b, _| {
                b.iter(|| runtime.execute(black_box(&regex_constant_compiled), black_box(&batch)))
            },
        );
        group.bench_with_input(
            BenchmarkId::new("regex_argument_patterns", rows),
            &rows,
            |b, _| {
                b.iter(|| runtime.execute(black_box(&regex_argument_compiled), black_box(&batch)))
            },
        );

        let batch = list_batch(rows);
        group.bench_with_input(BenchmarkId::new("list_builtins", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&list_compiled), black_box(&batch)))
        });
        group.bench_with_input(BenchmarkId::new("fixed_collection", rows), &rows, |b, _| {
            b.iter(|| {
                runtime
                    .execute(black_box(&fixed_collection_compiled), black_box(&batch))
                    .assured("the fixed collection benchmark has valid inputs")
            })
        });
        let batch = collection_batch(rows);
        group.bench_with_input(
            BenchmarkId::new("ragged_collection", rows),
            &rows,
            |b, _| {
                b.iter(|| {
                    runtime
                        .execute(black_box(&ragged_collection_compiled), black_box(&batch))
                        .assured("the ragged collection benchmark has valid inputs")
                })
            },
        );

        let batch = stateful_batch(&key_projection_compiled, rows);
        group.bench_with_input(BenchmarkId::new("key_projection", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&key_projection_compiled), black_box(&batch)))
        });

        let batch = stateful_batch(&window_aggregate_input_compiled, rows);
        group.bench_with_input(
            BenchmarkId::new("window_aggregate_input", rows),
            &rows,
            |b, _| {
                b.iter(|| {
                    runtime.execute(
                        black_box(&window_aggregate_input_compiled),
                        black_box(&batch),
                    )
                })
            },
        );

        let batch = stateful_batch(&correlate_key_compiled, rows);
        group.bench_with_input(BenchmarkId::new("correlate_key", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&correlate_key_compiled), black_box(&batch)))
        });

        let batch = correlation_batch(&correlate_output_compiled, rows);
        group.bench_with_input(BenchmarkId::new("correlate_output", rows), &rows, |b, _| {
            b.iter(|| runtime.execute(black_box(&correlate_output_compiled), black_box(&batch)))
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    execute_benches,
    unbounded_call_benches,
    batch_size_sweep_benches,
    conditional_arm_benches,
    numeric_kernel_benches,
    decimal_arithmetic::benches,
    datetime_kernel_benches,
    duration_kernel_benches,
    calendar_kernel_benches,
    membership_kernel_benches,
    network_kernel_benches,
    json_extraction_benches,
    string_search_benches,
    workloads::workload_shape_benches,
    list_statistics::list_statistic_benches,
    list_shapes::list_shape_benches,
    list_arithmetic::benches,
    conversions::conversion_benches,
    list_conversions::list_conversion_benches,
    node_selectors::node_tag_benches
);
criterion_main!(benches);
