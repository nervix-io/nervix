//! Measures columnar JSON encoding beside serde's direct row serialization.
//!
//! Layer: benchmark harness, outside the product layer order.
//!
//! - **Owns.** Repeatable JSON encoding inputs and throughput measurements.
//! - **Depends on.** The columnar JSON engine, Arrow, Criterion and serde.
//! - **Must not know.** Nervix graph plans, connector lifecycle or cluster state.

use std::hint::black_box;

use arrow_array::{ArrayRef, Decimal128Array, Float64Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{Field, Schema};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_columnar_json::{FieldNulls, JsonColumnSpec, JsonColumns, NestedNulls};
use nervix_primitives::sync::StdArc;
use serde::Serialize;

const ROWS: usize = 1_024;

#[derive(Serialize)]
struct ReferenceRow<'a> {
    id: u64,
    clean: &'a str,
    escaped: &'a str,
}

fn input_batch() -> RecordBatch {
    let clean = (0..ROWS)
        .map(|row| format!("plain Unicode café record {row}"))
        .collect::<Vec<_>>();
    let escaped = (0..ROWS)
        .map(|row| {
            if row % 4 == 0 {
                format!("quoted \" and slash \\ with newline \n record {row}")
            } else {
                format!("ordinary record {row}")
            }
        })
        .collect::<Vec<_>>();
    let columns: Vec<ArrayRef> = vec![
        StdArc::new(UInt64Array::from_iter_values(
            0..u64::try_from(ROWS).assured("benchmark row count fits u64"),
        )),
        StdArc::new(StringArray::from_iter_values(clean)),
        StdArc::new(StringArray::from_iter_values(escaped)),
    ];
    let fields = [
        Field::new("id", columns[0].data_type().clone(), false),
        Field::new("clean", columns[1].data_type().clone(), false),
        Field::new("escaped", columns[2].data_type().clone(), false),
    ];
    RecordBatch::try_new(StdArc::new(Schema::new(fields.to_vec())), columns)
        .assured("benchmark columns have equal row counts and declared Arrow types")
}

fn json_encode(criterion: &mut Criterion) {
    let batch = input_batch();
    let specs =
        ["id", "clean", "escaped"].map(|name| JsonColumnSpec::new(name, FieldNulls::Reject));
    let mut group = criterion.benchmark_group("json_encode_rows");
    group.throughput(Throughput::Elements(
        u64::try_from(ROWS).assured("benchmark row count fits u64"),
    ));
    group.bench_function("columnar", |b| {
        b.iter(|| {
            let columns = JsonColumns::new(black_box(&batch), &specs, NestedNulls::Reject)
                .assured("benchmark arrays have supported Arrow types");
            let mut output = Vec::with_capacity(128);
            for row in 0..ROWS {
                output.clear();
                columns
                    .write_row(row, &mut output)
                    .assured("benchmark fields are never null");
                black_box(&output);
            }
        });
    });
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .assured("benchmark id column is UInt64");
    let clean = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .assured("benchmark clean column is Utf8");
    let escaped = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .assured("benchmark escaped column is Utf8");
    group.bench_function("serde_rows", |b| {
        b.iter(|| {
            let mut output = Vec::with_capacity(128);
            for row in 0..ROWS {
                output.clear();
                serde_json::to_writer(
                    &mut output,
                    &ReferenceRow {
                        id: ids.value(row),
                        clean: clean.value(row),
                        escaped: escaped.value(row),
                    },
                )
                .assured("benchmark Vec writer and reference row cannot fail");
                black_box(&output);
            }
        });
    });
    group.finish();
}

fn json_number_columns(criterion: &mut Criterion) {
    let float = Float64Array::from_iter_values(
        (0..ROWS).map(|row| f64::from(u32::try_from(row).assured("the row index fits u32")) + 0.75),
    );
    let decimal =
        Decimal128Array::from_iter_values((0..ROWS).map(|row| {
            i128::from(u32::try_from(row).assured("the row index fits u32")) * 100 + 75
        }))
        .with_precision_and_scale(20, 2)
        .assured("the amount's digits are valid");
    let columns: [(&str, ArrayRef); 2] = [
        ("float", StdArc::new(float)),
        ("decimal", StdArc::new(decimal)),
    ];
    let mut group = criterion.benchmark_group("json_number_columns");
    group.throughput(Throughput::Elements(
        u64::try_from(ROWS).assured("the row count fits u64"),
    ));
    for (case, column) in columns {
        let schema = Schema::new(vec![Field::new(
            "amount",
            column.data_type().clone(),
            false,
        )]);
        let batch = RecordBatch::try_new(StdArc::new(schema), vec![column])
            .assured("the column has its declared Arrow type");
        let fields = [JsonColumnSpec::new("amount", FieldNulls::Reject)];
        group.bench_function(case, |b| {
            b.iter(|| {
                let columns = JsonColumns::new(black_box(&batch), &fields, NestedNulls::Reject)
                    .assured("the amount has a JSON column");
                let mut output = Vec::with_capacity(32);
                for row in 0..ROWS {
                    output.clear();
                    columns
                        .write_row(row, &mut output)
                        .assured("the amount fits");
                    black_box(&output);
                }
            });
        });
    }
    group.finish();
}

criterion_group!(benches, json_encode, json_number_columns);
criterion_main!(benches);
