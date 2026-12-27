//! Admitting acknowledged rows into a window and stepping past them, for Criterion.
//!
//! Layer: harness.
//! - **Owns.** A compiled `SUM` window route, one batch of rows that each carry their own tracked
//!   acknowledgement root, and the admission and stepping of those rows.
//! - **Depends on.** Language lowering, VM plans, acknowledgement roots and the production window
//!   admission and stepping owners.
//! - **Must not know.** Placement, transport, replication or emission.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "window row admission benchmark fixture")
)]

use std::num::NonZeroUsize;

use ahash::HashMap;
use arrow_array::{
    ArrayRef, Decimal128Array, Decimal256Array, Float64Array, Int64Array, RecordBatch,
};
use meticulous::ResultExt as _;
use nervix_approx_into::ApproxInto as _;
use nervix_models::{
    CreateSchema, DecimalType, ParseAsType, RelayName, SchemaField, Timestamp, i256,
};
use nervix_primitives::sync::{Arc, StdArc};
use nervix_vm::window::lower_window_assignments;

use super::{WindowAccumulatorPlan, WindowArgumentColumns};
use crate::{
    runtime::{
        CompiledWindowAggregateProgram, RelayMessage, WindowProcessorState,
        window_processor::{WindowAdmission, advance_window},
    },
    runtime_ack::{AckRootTracker, AckSet},
    runtime_schema::{
        CompiledSchema, RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow, compile_schema,
    },
};

/// One window's plan and one batch of rows, built outside the measured loop.
pub struct WindowRowAdmissionBenchmark {
    plan: WindowAccumulatorPlan,
    batch: Arc<RuntimeRecordBatch>,
    arguments: Arc<WindowArgumentColumns>,
    rows: NonZeroUsize,
    tracker: Arc<AckRootTracker>,
}

impl WindowRowAdmissionBenchmark {
    /// A `SUM` window over one batch of `rows` I64 readings.
    pub fn new(rows: NonZeroUsize) -> Self {
        let count = i64::try_from(rows.get()).assured("a benchmark window is addressable");
        let values: ArrayRef = StdArc::new(Int64Array::from_iter_values(0..count));
        Self::build(
            rows,
            ParseAsType::I64,
            ParseAsType::I64,
            "SET total = SUM(input.value)",
            values,
        )
    }

    /// A `SUM` window over one batch of `rows` F64 readings.
    pub fn new_f64(rows: NonZeroUsize) -> Self {
        let values: ArrayRef = StdArc::new(Float64Array::from_iter_values(
            (0..rows.get()).map(|row| row.approx_into::<f64>() * 0.01),
        ));
        Self::build(
            rows,
            ParseAsType::F64,
            ParseAsType::F64,
            "SET total = SUM(input.value)",
            values,
        )
    }

    /// A `SUM` window over one batch of `rows` `DECIMAL<10, 2>` readings (128-bit storage).
    pub fn new_decimal128(rows: NonZeroUsize) -> Self {
        let source = DecimalType::new(10, 2).assured("DECIMAL<10, 2> is valid");
        let target = DecimalType::new(18, 2).assured("DECIMAL<18, 2> is valid");
        let values: ArrayRef = StdArc::new(
            Decimal128Array::from_iter_values(
                (0..rows.get()).map(|row| i128::try_from(row).assured("row fits i128") * 100 + 25),
            )
            .with_data_type(source.arrow_data_type()),
        );
        Self::build(
            rows,
            ParseAsType::Decimal(source),
            ParseAsType::Decimal(target),
            "SET total = SUM(input.value)",
            values,
        )
    }

    /// A `SUM` window over one batch of `rows` `DECIMAL<40, 4>` readings (256-bit storage).
    pub fn new_decimal256(rows: NonZeroUsize) -> Self {
        let source = DecimalType::new(40, 4).assured("DECIMAL<40, 4> is valid");
        let target = DecimalType::new(50, 4).assured("DECIMAL<50, 4> is valid");
        let values: ArrayRef = StdArc::new(
            Decimal256Array::from_iter_values((0..rows.get()).map(|row| {
                i256::from_i128(i128::try_from(row).assured("row fits i128") * 10_000 + 25)
            }))
            .with_data_type(source.arrow_data_type()),
        );
        Self::build(
            rows,
            ParseAsType::Decimal(source),
            ParseAsType::Decimal(target),
            "SET total = SUM(input.value)",
            values,
        )
    }

    fn build(
        rows: NonZeroUsize,
        input_ty: ParseAsType,
        output_ty: ParseAsType,
        route: &str,
        values: ArrayRef,
    ) -> Self {
        let input = schema("reading", "value", input_ty);
        let output = schema("summary", "total", output_ty);
        let from = RelayName::try_from("readings").assured("the relay name is valid");
        let to = RelayName::try_from("summaries").assured("the relay name is valid");
        let construction = nervix_plexus::parse_route_construction(route)
            .assured("the benchmark route is valid Plexus");
        let aggregate = lower_window_assignments(&construction, output.arrow_schema().as_ref())
            .assured("the window route lowers")
            .inner;
        let schemas = HashMap::from_iter([
            (from.clone(), Arc::new(input.clone())),
            (to.clone(), Arc::new(output)),
        ]);
        let compiled = CompiledWindowAggregateProgram::compile(
            &aggregate,
            &[from],
            &to,
            &schemas,
            None,
            nervix_vm::CompileOptions::default(),
        )
        .assured("the benchmark route compiles");
        let plan = WindowAccumulatorPlan::new([&compiled.route], None, None);
        let arguments = Arc::new(WindowArgumentColumns::single(StdArc::clone(&values)));
        let input_schema = input.arrow_schema();
        let batch = RecordBatch::try_new(StdArc::clone(&input_schema), vec![values])
            .assured("the benchmark column matches");
        let batch = Arc::new(
            RuntimeRecordBatch::from_record_batch(input_schema, batch)
                .assured("the input batch is valid"),
        );
        Self {
            plan,
            batch,
            arguments,
            rows,
            tracker: Arc::new(AckRootTracker::default()),
        }
    }

    /// Admit every row of the batch, each with its own tracked acknowledgement root, into an empty
    /// window, then step past all of them, and answer how many rows the window retained.
    pub fn admit_and_step(&self) -> usize {
        let mut state = WindowProcessorState::new(&self.plan, 1);
        let mut run = Vec::with_capacity(self.rows.get());
        for row in 0..self.rows.get() {
            let at = Timestamp::from_unix_nanos(
                i64::try_from(row).assured("the benchmark row fits i64"),
            );
            let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(at, at);
            let record = RuntimeRow::new(Arc::clone(&self.batch), row, metadata)
                .assured("the row indexes its batch");
            let (acks, _completion) = AckSet::tracked_root(Arc::clone(&self.tracker));
            run.push(WindowAdmission {
                message: RelayMessage {
                    key: None,
                    record,
                    acks,
                },
                row,
            });
        }
        state.admit(&self.arguments, run);
        let retained = state.entries.len();
        advance_window(
            &mut state,
            Some(self.rows.get()),
            None,
            Timestamp::from_unix_nanos(i64::MAX),
        );
        retained
    }
}

fn schema(name: &str, field: &str, ty: ParseAsType) -> CompiledSchema {
    compile_schema(&CreateSchema {
        labels: Default::default(),
        name: name.try_into().assured("the schema name is valid"),
        fields: vec![SchemaField {
            name: field.try_into().assured("the field name is valid"),
            ty,
            optional: false,
            sensitive: false,
        }],
    })
}
