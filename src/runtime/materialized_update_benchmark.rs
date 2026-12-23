//! An opaque driver for measuring a materialized relay unit's update path, as its originator applies
//! rows: a newer row of a branch that already holds one, and the first row of a branch together
//! with its removal.
//!
//! Layer: test harness, compiled into the product only with the `benchmarks` feature.
//! - **Owns.** One materialized relay unit that originates locally, the branch keys and rows it
//!   applies, and the order of the measured operations.
//! - **Depends on.** The production materialized relay state and its originator.
//! - **Must not know.** Processors, waiters, the interconnect or replicas.
//!
//! Its public surface deliberately exposes benchmark operations instead of Nervix runtime
//! carriers, placements or stores.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use nervix_models::{DomainName, DomainNodeRef, FieldName, ModelKind, ModelName, Timestamp};

use super::*;
use crate::runtime_schema::{RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeValue};

/// A materialized relay unit, originated on this node, that holds one branch's row.
pub struct MaterializedUpdateBenchmark {
    runtime: Runtime,
    originator: MaterializedRelayStateOriginator,
    schema: StdArc<ArrowSchema>,
    held: Option<BranchKey>,
    added: Option<BranchKey>,
    /// The value and timestamp of the next row, so each row is newer than every row before it.
    next: i64,
}

impl MaterializedUpdateBenchmark {
    /// A unit whose state holds one row of one branch.
    pub async fn new() -> Self {
        let runtime = Runtime::new();
        let domain = DomainName::parse("benchmark").assured("the benchmark domain name is valid");
        let relay = ModelName::parse("profiles").assured("the benchmark relay name is valid");
        let schema_fingerprint = SchemaFingerprint::from_digest([7; 32]);
        runtime.publish_state_assignment(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(1),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint,
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
            },
        );
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(1).into(),
            domain,
            state: RuntimeState::MaterializedRelay {
                schema: schema_fingerprint,
            },
            kind: ModelKind::Relay,
            identifier: relay,
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let schema = StdArc::new(ArrowSchema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let mut assignment = runtime.replicated_materialized_stream_state(
            placement,
            StdArc::clone(&schema),
            None,
            Vec::new(),
            None,
        );
        let originator = assignment
            .originator
            .take()
            .assured("a unit with no assigned owners originates on this node");
        let mut benchmark = Self {
            runtime,
            originator,
            schema,
            held: Some(Self::tenant("held")),
            added: Some(Self::tenant("added")),
            next: 1,
        };
        benchmark.update_held_branch().await;
        benchmark
    }

    /// Applies a newer row of the branch the unit holds.
    pub async fn update_held_branch(&mut self) {
        let row = self.next_row();
        self.runtime
            .apply_materialized_stream_records(&mut self.originator, &self.held, [row])
            .await
            .assured("the benchmark's unit originates on this node");
    }

    /// Applies the first row of a branch the unit does not hold and then removes the branch, so
    /// every call leaves the unit as it found it.
    pub async fn add_and_remove_branch(&mut self) {
        let row = self.next_row();
        self.runtime
            .apply_materialized_stream_records(&mut self.originator, &self.added, [row])
            .await
            .assured("the benchmark's unit originates on this node");
        self.runtime
            .delete_materialized_stream_key(&mut self.originator, &self.added)
            .assured("the benchmark's unit originates on this node");
    }

    fn tenant(name: &str) -> BranchKey {
        BranchKey::from_fields([(
            FieldName::parse("tenant").assured("the benchmark field name is valid"),
            RuntimeValue::String(name.to_string()),
        )])
        .assured("one typed field forms a branch key")
    }

    fn next_row(&mut self) -> RuntimeRow {
        let value = self.next;
        self.next = value
            .checked_add(1)
            .assured("a benchmark applies fewer than 2^63 rows");
        let batch = RecordBatch::try_new(
            StdArc::clone(&self.schema),
            vec![StdArc::new(Int64Array::from(vec![value]))],
        )
        .assured("one column matches the benchmark schema");
        let at = Timestamp::from_unix_nanos(value);
        RuntimeRecordBatch::from_record_batch(StdArc::clone(&self.schema), batch)
            .assured("the batch was built with the benchmark schema")
            .runtime_row(
                0,
                RuntimeRecordMetadata::from_ingested_at_watermarks(at, at),
            )
            .assured("the batch holds one row")
    }
}
