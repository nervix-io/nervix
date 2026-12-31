//! Layer: data plane.
//! Owns: opening the copy of a materialized relay's rows that this node's store selects.
//! May depend on: the state store, the sealed form of a relay's rows and the executor that counts
//! for the relay's unit.
//! Must not know: who stored the copy, what a unit does with the opened rows, Plexus parsing, or
//! control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit that starts opens its stored rows once; no record waits for it"
    )
)]

use nervix_execution::Executor;
use nervix_models::CheckpointLineage;

use super::*;
use crate::runtime::materialized_snapshot::MaterializedSnapshotError;

impl Runtime {
    /// The copy of a relay's rows that this node's store selects for `placement`, read through one
    /// view of the database, and the owner history it was saved in. `None` when the store selects
    /// none.
    pub(super) async fn selected_relay_rows(
        &self,
        executor: &Executor,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<
        Option<(CheckpointLineage, SealedSource<'static>)>,
        RuntimePersistenceError,
    > {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        let store = store.clone();
        let opening = placement.clone();
        let charge = executor
            .reserve(
                nervix_execution::DataKind::Quiesce,
                crate::runtime::RESTORE_STATE_WORKING_BYTES,
            )
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let selected = executor
            .run_blocking(charge, move |_charge, cancellation| {
                cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)?;
                store.selected_copy(&opening)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        let Some(selected) = selected else {
            return Ok(None);
        };
        let source = SealedSource::stored(executor.clone(), selected.reader);
        Ok(Some((selected.metadata.lineage, source)))
    }

    /// Opens `source`, the sealed rows of a relay with `schema` that were saved in the owner
    /// history `lineage`. The opening takes the container's state-read share before it admits the
    /// sections it reads against Data.
    pub(super) async fn open_relay_rows(
        &self,
        executor: &Executor,
        schema: &StdArc<arrow_schema::Schema>,
        lineage: CheckpointLineage,
        source: SealedSource<'_>,
    ) -> error_stack::Result<RestoredMaterializedSnapshot, RuntimePersistenceError> {
        let opened = RestoredMaterializedSnapshot::open_relay(executor, schema, source).await;
        let mut restored = opened.map_err(|error| {
            // A refusal of the work that reads the snapshot judged nothing about its bytes.
            let failure = match error.current_context() {
                MaterializedSnapshotError::Admission => RuntimePersistenceError::StorageAdmission,
                MaterializedSnapshotError::Execution => RuntimePersistenceError::StorageExecution,
                _ => RuntimePersistenceError::DecodeState,
            };
            error.change_context(failure)
        })?;
        restored.lineage = lineage;
        Ok(restored)
    }
}
