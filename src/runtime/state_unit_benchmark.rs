//! One whole unit whose state a statement can change, run by its production tasks, for measuring
//! what its message path spends while no statement runs on it.
//!
//! This module only exists with the `benchmarks` feature. Its public surface exposes benchmark
//! operations and what they produced, never Nervix runtime carriers.
//!
//! Layer: harness.
//! - **Owns.** The relay that feeds one unit, and the rows a measurement hands it: a deduplicator's
//!   supervisor and branch task, or a materialized relay's state task.
//! - **Depends on.** The planned processor of the branch benchmark, the production unit tasks and
//!   the node's state registry.
//! - **Must not know.** Statements, schedules, interconnect or control-plane placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "drives one unit with state through its production tasks"
    )
)]

use std::{num::NonZeroUsize, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ModelKind, ModelName, RelayName, SchemaFingerprint, Unit};
use nervix_primitives::sync::{Arc, watch};

use super::{
    MaterializedRelayStateRead, ProcessorRuntimeContext, RelayBroadcast, RelayPartitioning,
    RelayRecordBatch, RelayRuntimeFanIn, Runtime, RuntimeState, RuntimeStatePlacement,
    ScheduledNodeTask, TaskStopWait,
    materialized_read::MaterializedStateWait,
    processor_branch_benchmark::{
        DrainedOutput, FixtureExecution, FixtureProcessor, PlannedProcessor, event_batch,
        event_schema, name, running_domain,
    },
    processor_branch_task::spawn_processor_node_runtime_with_handoffs,
    relay_state_task::{RelayStateTask, RelayStateTaskSpec},
};
use crate::{
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{CompiledSchema, RuntimeValue},
};

/// The batches the feeding relay keeps before it holds its producer back.
const INPUT_CAPACITY: usize = 64;
/// How long a unit waits between two looks for expired branches: longer than any measurement.
const NO_EXPIRY: Duration = Duration::from_secs(3_600);

/// The unit one measurement runs, and what its rows do there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateUnitBenchmarkCase {
    /// A deduplicator sees every row for the first time, remembers its key for ten milliseconds and
    /// passes the row on.
    Deduplicator,
    /// A materialized relay keeps every row it takes as its one record, until the next row.
    MaterializedRelay,
}

/// The running unit, and what shows that it took the rows it was handed.
enum MeasuredUnit {
    Deduplicator {
        shutdown: watch::Sender<bool>,
        task: ScheduledNodeTask,
        output: DrainedOutput,
    },
    MaterializedRelay {
        task: RelayStateTask,
        records: MaterializedRelayStateRead,
    },
}

/// A running unit with state and the relay that feeds it.
pub struct StateUnitBenchmark {
    runtime: Runtime,
    unit: MeasuredUnit,
    input: RelayBroadcast<RelayRecordBatch>,
    schema: Arc<CompiledSchema>,
    rows: NonZeroUsize,
    /// The rows handed to the unit so far. The next row takes this number as its identity and as
    /// its ingestion time, so no two rows share a key and every row is newer than the last.
    handed: i64,
}

impl StateUnitBenchmark {
    /// Starts the unit of `case`, which takes batches of `rows` rows.
    pub async fn new(case: StateUnitBenchmarkCase, rows: NonZeroUsize) -> Self {
        let capacity = NonZeroUsize::new(INPUT_CAPACITY).verified("a fixed nonzero capacity");
        let input = RelayBroadcast::with_capacity(capacity);
        let receiver = RelayRuntimeFanIn::new(input.new_receiver());
        let (runtime, schema, unit) = match case {
            StateUnitBenchmarkCase::Deduplicator => {
                let PlannedProcessor {
                    runtime,
                    domain,
                    inputs,
                    schema,
                    template,
                    output,
                    ..
                } = PlannedProcessor::plan(
                    FixtureProcessor::Deduplicator { max_time: "10ms" },
                    FixtureExecution::default(),
                )
                .await;
                let (shutdown, _) = watch::channel(false);
                let relay = inputs
                    .into_iter()
                    .next()
                    .verified("a fixture deduplicator reads one relay");
                let task = spawn_processor_node_runtime_with_handoffs(
                    ProcessorRuntimeContext::new(runtime.clone(), domain),
                    &shutdown,
                    template,
                    vec![(relay, receiver)],
                    Vec::new(),
                    NO_EXPIRY,
                );
                let unit = MeasuredUnit::Deduplicator {
                    shutdown,
                    task,
                    output,
                };
                (runtime, schema, unit)
            }
            StateUnitBenchmarkCase::MaterializedRelay => {
                let runtime = Runtime::default();
                let schema = event_schema();
                let unit = Self::materialized_relay(&runtime, &schema, receiver);
                (runtime, schema, unit)
            }
        };
        Self {
            runtime,
            unit,
            input,
            schema,
            rows,
            handed: 0,
        }
    }

    /// Starts the state task of an unparametrized materialized relay that reads `receiver`.
    fn materialized_relay(
        runtime: &Runtime,
        schema: &CompiledSchema,
        receiver: RelayRuntimeFanIn,
    ) -> MeasuredUnit {
        let domain = running_domain(runtime);
        let relay = name::<RelayName>("measured");
        let mut assignment = runtime.replicated_materialized_stream_state(
            RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: domain.clone(),
                state: RuntimeState::MaterializedRelay {
                    schema: SchemaFingerprint::from_digest([7; 32]),
                },
                kind: ModelKind::Relay,
                identifier: ModelName::from(&relay),
                unit: Unit::SINGLE,
                branch_key: None,
            },
            schema.arrow_schema(),
            None,
            Vec::new(),
            None,
        );
        let state = assignment
            .originator
            .take()
            .verified("the unit is the only one that updates the relay's record");
        let records = state.read().clone();
        let task = runtime.spawn_relay_state_task(
            &domain,
            RelayStateTaskSpec {
                relay,
                unit: Unit::SINGLE,
                partitioning: RelayPartitioning::Whole,
                state,
                parametrizer: None,
                receiver,
                transition: None,
                parked_capacity: INPUT_CAPACITY,
            },
        );
        MeasuredUnit::MaterializedRelay { task, records }
    }

    /// Hands the unit `batches` batches and waits until it has finished the last one. A unit takes
    /// its input in order, so it has finished all of them then.
    pub async fn run(&mut self, batches: u64) {
        let mut last = None;
        for _ in 0..batches {
            nervix_primitives::task::consume_budget().await;
            let last_row = match &self.unit {
                MeasuredUnit::Deduplicator { .. } => {
                    let (root, finished) = AckSet::root();
                    last = Some(finished);
                    root
                }
                // A relay's state task gets the rows without their acknowledgements.
                MeasuredUnit::MaterializedRelay { .. } => AckSet::empty(),
            };
            let batch = self.next_batch(last_row);
            self.input
                .broadcast(batch)
                .await
                .assured("the unit reads its relay until it is stopped");
        }
        match &self.unit {
            MeasuredUnit::Deduplicator { .. } => {
                if let Some(last) = last {
                    assert_eq!(last.wait().await, AckOutcome::Ack);
                }
            }
            MeasuredUnit::MaterializedRelay { .. } => self.until_newest_row_is_kept().await,
        }
    }

    /// Waits until the relay keeps the newest row it was handed. Its state task wakes the readers of
    /// its records after each batch.
    async fn until_newest_row_is_kept(&self) {
        let mut changed =
            MaterializedStateWait::new(&self.runtime.inner.materialized_state_changed);
        while !self.took_every_row() {
            nervix_primitives::task::consume_budget().await;
            changed.changed().await;
            changed.register_again();
        }
    }

    /// The next batch, whose last row carries `last_row`.
    fn next_batch(&mut self, last_row: AckSet) -> RelayRecordBatch {
        let first = self.handed;
        let mut ingested = Vec::with_capacity(self.rows.get());
        for _ in 0..self.rows.get() {
            ingested.push(self.handed);
            self.handed = self
                .handed
                .checked_add(1)
                .assured("a measurement hands over fewer than 2^63 rows");
        }
        let mut before_last = self.rows.get() - 1;
        let mut last_row = Some(last_row);
        event_batch(
            &self.schema,
            first,
            ingested,
            |row| row,
            || match before_last.checked_sub(1) {
                Some(left) => {
                    before_last = left;
                    AckSet::empty()
                }
                None => last_row.take().verified("a batch has one last row"),
            },
        )
    }

    /// Whether the unit did its work with every row it was handed: the deduplicator passed each one
    /// on, the relay keeps the newest one.
    pub fn took_every_row(&self) -> bool {
        match &self.unit {
            MeasuredUnit::Deduplicator { output, .. } => {
                Ok(output.delivered()) == u64::try_from(self.handed)
            }
            MeasuredUnit::MaterializedRelay { records, .. } => {
                let Some(record) = records.record(&None) else {
                    return self.handed == 0;
                };
                let newest = self
                    .handed
                    .checked_sub(1)
                    .assured("the relay keeps a record only of a row it was handed");
                let identity = record
                    .row
                    .value_at(0)
                    .assured("the record has the columns of the event schema");
                identity == Some(RuntimeValue::I64(newest))
            }
        }
    }

    /// Stops the unit and what it runs on.
    pub async fn stop(self) {
        let Self { runtime, unit, .. } = self;
        match unit {
            MeasuredUnit::Deduplicator {
                shutdown,
                task,
                output,
            } => {
                shutdown.send_replace(true);
                task.task
                    .await
                    .assured("the unit's supervisor ends without a panic");
                output.end(runtime).await;
            }
            MeasuredUnit::MaterializedRelay { task, .. } => {
                task.stop(TaskStopWait::Finish {
                    report_after: Duration::from_secs(60),
                })
                .await
                .assured("the relay's state task ends by itself");
            }
        }
    }
}
