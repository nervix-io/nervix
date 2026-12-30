//! One route's window state, driven the way its branch task drives it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Compiling the window of a test, and admitting, stepping and emitting its rows.
//! - **Depends on.** The window processor and the shared fixtures.
//! - **Must not know.** The relays, the placement and the branch task around the window.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// One compiled single-route window processor state, driven the way its branch task drives it.
pub(in crate::runtime) struct TestWindow {
    pub(in crate::runtime) executor: Executor,
    pub(in crate::runtime) plan: WindowAccumulatorPlan,
    pub(in crate::runtime) compiled: CompiledWindowAggregateProgram,
    pub(in crate::runtime) input_schema: Arc<CompiledSchema>,
    pub(in crate::runtime) output_schema: Arc<CompiledSchema>,
    /// The branch that every admitted row carries. None for an unparametrized window.
    pub(in crate::runtime) key: Option<BranchKey>,
    pub(in crate::runtime) state: WindowProcessorState,
}

impl TestWindow {
    pub(in crate::runtime) fn new(
        set: &str,
        input: &[OptionalTestField],
        output: &[OptionalTestField],
    ) -> Self {
        Self::with_message_width(set, input, output, None)
    }

    /// Compile with the count-only width supplied by the production window plan.
    pub(in crate::runtime) fn with_message_width(
        set: &str,
        input: &[OptionalTestField],
        output: &[OptionalTestField],
        window_message_width: Option<std::num::NonZeroU64>,
    ) -> Self {
        Self::with_settings(
            set,
            input,
            output,
            window_message_width,
            nervix_vm::VmSettings::default(),
        )
    }

    pub(in crate::runtime) fn with_settings(
        set: &str,
        input: &[OptionalTestField],
        output: &[OptionalTestField],
        window_message_width: Option<std::num::NonZeroU64>,
        settings: nervix_vm::VmSettings,
    ) -> Self {
        let input_schema = test_optional_schema(input);
        let output_schema = test_optional_schema(output);
        let input_relay = named::<RelayName>("events");
        let output_relay = named::<RelayName>("summary");
        let relay_schemas = HashMap::from_iter([
            (input_relay.clone(), input_schema.clone()),
            (output_relay.clone(), output_schema.clone()),
        ]);
        let compiled = CompiledWindowAggregateProgram::compile(
            &window_aggregate(set, &output_schema.arrow_schema()),
            &[input_relay],
            &output_relay,
            &relay_schemas,
            None,
            nervix_vm::CompileOptions {
                settings,
                window_message_width,
                ..nervix_vm::CompileOptions::default()
            },
        )
        .expect("the test window route should compile");
        let sketch_layout = compiled
            .route
            .demands
            .iter()
            .any(|demand| demand.sketch.is_some())
            .then(|| {
                WindowPaneLayout::for_width_and_step(Duration::from_secs(2), Duration::from_secs(1))
                    .verified("the test window has valid duration panes")
            });
        let max_state_bytes = sketch_layout.and_then(|_| NonZeroU64::new(1_048_576));
        let plan = WindowAccumulatorPlan::new([&compiled.route], sketch_layout, max_state_bytes);
        let state = WindowProcessorState::new(&plan, 1);
        Self {
            executor: Executor::default(),
            plan,
            compiled,
            input_schema,
            output_schema,
            key: None,
            state,
        }
    }

    /// Evaluate one batch of `columns`, in input schema order, whose rows carry `timestamps`
    /// as watermarks, admit every admissible row, and answer why the others were refused.
    pub(in crate::runtime) async fn admit(
        &mut self,
        columns: Vec<ArrayRef>,
        timestamps: &[i64],
    ) -> Vec<String> {
        let acks = vec![AckSet::empty(); timestamps.len()];
        self.admit_acknowledged(columns, timestamps, acks).await
    }

    /// Like [`Self::admit`], where each row's message carries the acknowledgement set at its index.
    pub(in crate::runtime) async fn admit_acknowledged(
        &mut self,
        columns: Vec<ArrayRef>,
        timestamps: &[i64],
        acks: Vec<AckSet>,
    ) -> Vec<String> {
        let schema = self.input_schema.arrow_schema();
        let batch = RecordBatch::try_new(StdArc::clone(&schema), columns)
            .expect("the test columns should match the input schema");
        let carrier = Arc::new(
            RuntimeRecordBatch::from_record_batch(schema, batch)
                .expect("the test batch should be a valid relay batch"),
        );
        let mut evaluated = evaluate_window_arguments(
            &self.executor,
            &self.plan,
            std::slice::from_ref(&self.compiled),
            &carrier,
            Timestamp::from_unix_nanos(1),
        )
        .await
        .expect("the test batch's arguments should evaluate");
        let mut refused = Vec::new();
        let mut run = Vec::new();
        for ((row, timestamp), acks) in timestamps.iter().enumerate().zip(acks) {
            if let Some(refusal) = evaluated.take_refusal(row) {
                refused.push(refusal.current_context().to_string());
                continue;
            }
            let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(
                Timestamp::from_unix_nanos(*timestamp),
                Timestamp::from_unix_nanos(*timestamp),
            );
            let record = RuntimeRow::new(carrier.clone(), row, metadata)
                .expect("every test row is inside its batch");
            let message = RelayMessage {
                key: self.key.clone(),
                record,
                acks,
            };
            run.push(WindowAdmission { message, row });
        }
        if let Err(error) = self
            .state
            .check_admission(&self.plan, Some(&evaluated.columns), &run)
        {
            refused.push(error.current_context().to_string());
        } else {
            self.state.admit(&evaluated.columns, run);
        }
        refused
    }

    pub(in crate::runtime) fn step(&mut self, count: usize, removed_at: i64) {
        let removed = self
            .state
            .retract_oldest(count, Timestamp::from_unix_nanos(removed_at));
        assert_eq!(removed.len(), count, "a test steps only over retained rows");
    }

    pub(in crate::runtime) async fn emit(
        &self,
    ) -> error_stack::Result<RuntimeRecordBatch, WindowProcessorError> {
        window_processor::evaluate_window_aggregate(
            &self.executor,
            &self.compiled,
            &self.state,
            &self.output_schema,
            Timestamp::from_unix_nanos(42),
        )
        .await
    }

    pub(in crate::runtime) async fn emitted(&self) -> RuntimeRecordBatch {
        self.emit()
            .await
            .expect("the window aggregate should evaluate")
    }
}
