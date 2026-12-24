//! Opaque drivers for measuring the saves of WASM guests, in memory and against a real state store.
//!
//! This module only exists with the `benchmarks` feature. Its public surface deliberately exposes
//! benchmark operations instead of Nervix runtime carriers, placements or stores.

use std::path::Path;

use fjall::Database;
use meticulous::ResultExt as _;
use nervix_execution::Executor;
use nervix_models::{
    DomainName, FieldName, ModelKind, ModelName, SchemaFingerprint, SettingDefinition as _,
    WasmStateGeneration,
};
use nervix_primitives::sync::Arc;
use tempfile::TempDir;

use super::{
    BranchKey, ReplicatedWasmProcessorState, RestoreStagingMaxBytes, RuntimeState,
    RuntimeStatePlacement, RuntimeStateStore,
    snapshot_staging::{SnapshotStaging, SnapshotStagingLimits},
};
use crate::{node_files::NodeFiles, runtime_schema::RuntimeValue};

/// Branch guest states of one WASM processor, saved in memory and written to a state store of their
/// own.
pub struct WasmCheckpointBenchmark {
    store: Arc<RuntimeStateStore>,
    executor: Executor,
    staging: SnapshotStaging,
    branches: Vec<ReplicatedWasmProcessorState>,
    state_bytes: usize,
    _directory: TempDir,
}

impl WasmCheckpointBenchmark {
    /// A state store in a fresh directory under `parent`, and `branches` branch states that each
    /// save `state_bytes` bytes at a time. `parent` decides what a write costs, so a measurement of
    /// writes needs a directory on the storage being measured.
    pub fn new(parent: &Path, branches: usize, state_bytes: usize) -> Self {
        let directory = tempfile::Builder::new()
            .prefix("wasm-checkpoint-benchmark")
            .tempdir_in(parent)
            .assured("the benchmark parent directory is writable");
        let database = Database::builder(directory.path())
            .open()
            .assured("a fresh benchmark directory opens as a database");
        let executor = Executor::default();
        let store = Arc::new(
            RuntimeStateStore::from_database(
                database,
                executor.clone(),
                RestoreStagingMaxBytes::default_value(&()).as_u64(),
                nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
            )
            .assured("a fresh database opens as a runtime state store"),
        );
        let staging = SnapshotStaging::new_for_node(
            directory.path().join("staging"),
            executor.clone(),
            SnapshotStagingLimits::default(),
            NodeFiles::unowned(),
        );
        let domain = DomainName::parse("benchmark").assured("the benchmark domain name is valid");
        let processor = ModelName::parse("guest").assured("the benchmark processor name is valid");
        let tenant = FieldName::parse("tenant").assured("the benchmark branch field is valid");
        let branches = (0..branches)
            .map(|branch| {
                let key = BranchKey::from_fields([(
                    tenant.clone(),
                    RuntimeValue::String(format!("tenant-{branch}")),
                )])
                .assured("a benchmark branch key names one field");
                let placement = RuntimeStatePlacement {
                    checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                    domain: domain.clone(),
                    state: RuntimeState::WasmProcessor {
                        schema: SchemaFingerprint::from_digest([0; 32]),
                        generation: WasmStateGeneration::FIRST,
                    },
                    kind: ModelKind::WasmProcessor,
                    identifier: processor.clone(),
                    unit: nervix_models::Unit::SINGLE,
                    branch_key: Some(key),
                };
                ReplicatedWasmProcessorState::new(
                    placement,
                    None,
                    Arc::new(nervix_primitives::publication::ArcSwapOption::empty()),
                )
            })
            .collect();
        Self {
            store,
            executor,
            staging,
            branches,
            state_bytes,
            _directory: directory,
        }
    }

    /// Save every branch's guest state in memory once, as a branch's task does after each callback
    /// before it answers the callback's inputs.
    pub fn save_every_branch(&self) {
        for branch in &self.branches {
            branch.save(vec![7; self.state_bytes]);
        }
    }

    /// Save every branch's guest state once and write it to the store, all branches at the same
    /// time, as their snapshot tasks do at each snapshot interval.
    pub async fn write_every_branch(&self) {
        let writes = self.branches.iter().map(|branch| async move {
            branch.save(vec![7; self.state_bytes]);
            branch
                .saves
                .persist_published(&self.store, &self.executor, &self.staging)
                .await
                .assured("a benchmark save reaches its fresh store");
        });
        futures_util::future::join_all(writes).await;
    }
}
