//! Layer: data plane.
//! Owns: the copy of a materialized relay's rows in this node's store, as the relay's unit uses it:
//! opening the copy the store selects, and one round of a replica, which stores what the relay's
//! owner holds, takes the stored rows into memory and says which revision this node may confirm.
//! May depend on: the relay's replicated state, the state store, the sealed snapshot exchange and
//! the executor that counts for the relay's unit.
//! Must not know: how a snapshot crosses the interconnect, what wakes a replica, how a
//! confirmation reaches the owner, Plexus parsing, or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a replica stores and installs one copy for each save the relay's owner offers, \
                  and a unit that starts opens its stored rows once; no record waits for either"
    )
)]

use nervix_execution::Executor;
use nervix_models::{CheckpointLineage, CheckpointRevision};

use super::*;
use crate::runtime::materialized_snapshot::MaterializedSnapshotError;

/// The copy of a materialized relay's rows that this node keeps for the relay's owner.
///
/// The relay's replica task owns it alone. The task stores the rows before it takes them into
/// memory, so what it confirms survives this node: a forced takeover reads stored copies alone and
/// drops what a node has only in memory. The relay's checkpoint writer runs beside the task and
/// saves what reached the memory of a replica in another way: rows this node applied itself while
/// it owned the unit, and rows it took for a promotion that failed.
pub(super) struct RelayReplica {
    /// What this node stored of the rows, and what it has in memory.
    rows: MaterializedRelayStatePersistence,
    installer: MaterializedRelaySnapshotInstaller,
    /// Counts the rows it opens for the relay's unit.
    executor: Executor,
}

impl RelayReplica {
    pub(super) fn new(
        runtime: &Runtime,
        rows: MaterializedRelayStatePersistence,
        installer: MaterializedRelaySnapshotInstaller,
    ) -> Self {
        let executor = runtime.executor_for_unit(&rows.read().placement().unit_ref());
        Self {
            rows,
            installer,
            executor,
        }
    }

    pub(super) fn placement(&self) -> &RuntimeStatePlacement {
        self.rows.read().placement()
    }

    pub(super) fn replication(&self) -> &CheckpointReplication {
        self.rows.read().replication()
    }

    /// The newest revision of the rows this node stored.
    pub(super) fn stored_revision(&self) -> CheckpointRevision {
        self.rows.last_persisted_revision()
    }

    fn persist_failed(&self, lsm: u64) -> StateReplicationError {
        StateReplicationError::Persist {
            placement: self.placement().clone(),
            lsm,
        }
    }

    /// Replace the rows in memory with `stored`, which this node's store has.
    ///
    /// Memory can be ahead of them, because a promotion that is under way reads the owner's newest
    /// rows into memory by itself. Then memory keeps its rows, and this node still has the stored
    /// ones to confirm.
    fn take_into_memory(
        &self,
        stored: RestoredMaterializedSnapshot,
    ) -> error_stack::Result<(), StateReplicationError> {
        let Err(refusal) = self.installer.install(stored) else {
            return Ok(());
        };
        if let RuntimeStateOperationError::MaterializedSnapshotRevision { .. } =
            refusal.current_context()
        {
            return Ok(());
        }
        Err(
            refusal.change_context(StateReplicationError::InstallStoredCopy {
                placement: self.placement().clone(),
            }),
        )
    }
}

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
        match RestoredMaterializedSnapshot::open_relay(executor, schema, source).await {
            Ok(mut restored) => {
                restored.lineage = lineage;
                Ok(restored)
            }
            Err(error) => {
                // A refusal of the work that reads the snapshot judged nothing about its bytes.
                let failure = match error.current_context() {
                    MaterializedSnapshotError::Admission => {
                        RuntimePersistenceError::StorageAdmission
                    }
                    MaterializedSnapshotError::Execution => {
                        RuntimePersistenceError::StorageExecution
                    }
                    _ => RuntimePersistenceError::DecodeState,
                };
                Err(error.change_context(failure))
            }
        }
    }

    /// One round of a relay's replica: store what `owner` holds of the rows beyond this node's
    /// stored copy, and take what the store then has into memory. Returns the revision this node
    /// may confirm, or `None` when it has nothing to confirm.
    ///
    /// A relay without a row has nothing to confirm. Neither has a node without a state store,
    /// which only unit tests construct: it copies no rows.
    pub(super) async fn follow_relay_rows(
        &self,
        owner: &ClusterNodeName,
        replica: &RelayReplica,
    ) -> error_stack::Result<Option<CheckpointRevision>, StateReplicationError> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        // Rows that are only in memory are asked for again, because nothing may confirm them, and
        // so are rows that are only in the store, because a reader here would not see them.
        let after = replica
            .stored_revision()
            .min(replica.rows.read().current_revision());
        let received = self
            .receive_materialized_copy(owner, replica.placement(), after, store)
            .await
            .change_context_lazy(|| StateReplicationError::Request {
                target: owner.clone(),
                placement: replica.placement().clone(),
            })?;
        let confirmable = match received {
            Some(received) => self.take_relay_copy(store, replica, received).await?,
            // An owner that has nothing newer may not know that this node holds its rows. The
            // acknowledgement of an earlier replica task can have ended with that task, and an
            // owner that opened the relay again keeps no record of earlier ones. The store can
            // have selected the copy before anything forced it to disk.
            None => {
                store
                    .synchronize()
                    .await
                    .change_context_lazy(|| replica.persist_failed(after.lsm))?;
                Some(after)
            }
        };
        Ok(confirmable.filter(|confirmable| confirmable.lsm > 0))
    }

    /// Have `store` select `received` and force it to disk, take the copy the store then selects
    /// into memory, and return its revision.
    ///
    /// The rows are opened before their revision counts as stored here, so a copy this node cannot
    /// open is asked for again. It counts as stored before the rows are in memory, so the relay's
    /// checkpoint writer never finds them unsaved.
    pub(super) async fn take_relay_copy(
        &self,
        store: &Arc<RuntimeStateStore>,
        replica: &RelayReplica,
        received: ReceivedCopy,
    ) -> error_stack::Result<Option<CheckpointRevision>, StateReplicationError> {
        let offered = received.metadata().revision();
        let persist_failed = || replica.persist_failed(offered.lsm);
        let selected = received
            .install_if_newer()
            .await
            .change_context_lazy(persist_failed)?;
        if selected.is_none() {
            // The store kept a copy it had selected before, which nothing may have forced to disk.
            store
                .synchronize()
                .await
                .change_context_lazy(persist_failed)?;
        }
        let open_failed = || StateReplicationError::OpenStoredCopy {
            placement: replica.placement().clone(),
        };
        let selected = self
            .selected_relay_rows(&replica.executor, replica.placement())
            .await
            .change_context_lazy(open_failed)?;
        let Some((lineage, source)) = selected else {
            return Ok(None);
        };
        let rows = self
            .open_relay_rows(
                &replica.executor,
                replica.rows.read().schema(),
                lineage,
                source,
            )
            .await
            .change_context_lazy(open_failed)?;
        let stored = CheckpointRevision::new(rows.lineage, rows.revision);
        // A restore can have replaced the state these rows belonged to, and a takeover can have
        // had the store select a copy for a later owner. Both also replace this replica, and
        // neither copy is one the owner that offered this one may count on.
        if stored.lineage != offered.lineage || stored < offered {
            return Ok(None);
        }
        replica.rows.record_persisted(stored, stored.lineage);
        replica.take_into_memory(rows)?;
        Ok(Some(stored))
    }
}
