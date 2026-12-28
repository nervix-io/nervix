//! Admitted storage work for a fenced restore installation.
//!
//! Layer: control plane.
//! - **Owns.** Bounded storage admission and the applied authority guard through each step of a
//!   checkpoint's upload, durable publication, cleanup and runtime handle clearing.
//! - **Depends on.** Consensus installation authority, the executor and runtime checkpoint APIs.
//! - **Must not know.** Database keys, checkpoint encoding or archive record encoding.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "stopped-domain restore storage is admitted lifecycle work"
    )
)]

use std::{collections::BTreeSet, io::Read as _};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{AdmissionError, Cancellation, MemoryClass, Reservation};
use nervix_interconnect::RemoteOperationFailure;
use nervix_models::{DomainName, RestoreStateAuthority};
use nervix_primitives::sync::Arc;
use tracing::{debug, warn};

use super::interconnect::{RestoreStateInventory, failed, failure_context};
use crate::{
    application::{maintenance::StagingRound, session_service::SessionServiceImpl},
    runtime::{
        BackupStateCaptureError, RESTORE_STATE_CHUNK_BYTES, RESTORE_STATE_WORKING_BYTES,
        RestoredRuntimeState, RestoredUploadIdentity, Runtime, StagedArtifact, UploadStart,
    },
};

/// The bytes of a restored checkpoint that one staged file holds.
#[derive(Clone)]
pub(in crate::application) struct StagedBytes {
    pub(in crate::application) file: Arc<StagedArtifact>,
    /// Where they start in the file.
    pub(in crate::application) position: u64,
    pub(in crate::application) length: u64,
}

impl SessionServiceImpl {
    /// Run one restore checkpoint maintenance sweep, when bulk memory has room for its working set.
    /// A sweep that fails is reported; the next input runs another.
    pub(in crate::application) async fn sweep_restore_checkpoint_staging(&self) -> StagingRound {
        let Some(charge) = self.restore_maintenance_charge() else {
            return StagingRound::NoMemory;
        };
        let executor = self.inner.runtime.executor();
        let service = self.clone();
        let result = executor
            .run_blocking(charge, move |_charge, cancellation| {
                service
                    .inner
                    .consensus
                    .with_restore_state_reclamation(|retention| {
                        service.inner.runtime.reclaim_restore_checkpoint_staging(
                            |domain, generation| retention.retains(domain, generation),
                            cancellation,
                        )
                    })
            })
            .await;
        match result {
            Ok(Ok(observation)) => self
                .inner
                .runtime
                .metrics()
                .record_restore_staging(observation),
            Ok(Err(error)) => {
                warn!(error = %format!("{error:#}"), "restore checkpoint maintenance failed")
            }
            Err(error) => warn!(
                error = %format_args!("{error:#}"),
                "restore checkpoint maintenance executor failed"
            ),
        }
        StagingRound::Done
    }

    /// Reclaim the chunk sets at `addresses`, whose last holds were released or whose headers a
    /// purge removed, when bulk memory has room for the working set. A reclamation that fails is
    /// reported; the next input runs another.
    pub(in crate::application) async fn reclaim_released_copies(
        &self,
        addresses: &BTreeSet<Vec<u8>>,
    ) -> StagingRound {
        let Some(charge) = self.restore_maintenance_charge() else {
            return StagingRound::NoMemory;
        };
        let executor = self.inner.runtime.executor();
        let service = self.clone();
        let addresses = addresses.clone();
        let result = executor
            .run_blocking(charge, move |_charge, cancellation| {
                service
                    .inner
                    .runtime
                    .reclaim_released_copies(&addresses, cancellation)
            })
            .await;
        match result {
            Ok(Ok(bytes)) => self
                .inner
                .runtime
                .metrics()
                .record_restore_staging_reclaimed(bytes),
            Ok(Err(error)) => {
                warn!(error = %format!("{error:#}"), "released checkpoint copy reclamation failed")
            }
            Err(error) => warn!(
                error = %format_args!("{error:#}"),
                "released checkpoint copy reclamation executor failed"
            ),
        }
        StagingRound::Done
    }

    /// Reports the chunks header switches removed since they were last reported as reclaimed.
    pub(in crate::application) fn report_replaced_restore_chunks(&self) {
        let bytes = self.inner.runtime.take_replaced_chunk_bytes();
        if bytes > 0 {
            self.inner
                .runtime
                .metrics()
                .record_restore_staging_reclaimed(bytes);
        }
    }

    /// The working set of one staging round, or `None` when the bulk class has no room for it now
    /// and the round is skipped. A refusal other than a full class is reported and also skips.
    fn restore_maintenance_charge(&self) -> Option<Reservation> {
        let charge = self.restore_maintenance_working_set();
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .restore_maintenance_asked_for_bulk_memory(self.inner.consensus.local_node_id());
        match charge {
            Ok(charge) => charge,
            Err(error) => {
                warn!(
                    error = %format_args!("{error:#}"),
                    "restore checkpoint maintenance admission failed"
                );
                None
            }
        }
    }

    /// One round's working set, charged only from room the bulk class has free now, or `None` when
    /// the class cannot hold it now and the round owes the declared memory retry. A working set
    /// larger than the whole class is refused.
    ///
    /// The charge never waits in the class's queue. A place there takes every byte the class
    /// releases until it is satisfied, so it would hold every other bulk charge on the node behind
    /// it, including the next charge of an operation that holds part of the room it waits for. That
    /// operation could then never release its part, nor the sweep take its working set, while the
    /// rest of the class stays occupied.
    fn restore_maintenance_working_set(
        &self,
    ) -> Result<Option<Reservation>, Report<AdmissionError>> {
        let executor = self.inner.runtime.executor();
        let bulk = executor.memory(MemoryClass::Bulk);
        let room = bulk
            .capacity_bytes
            .checked_sub(bulk.reserved_bytes)
            .assured("a budget never reserves more than its capacity");
        // A working set the whole class could never hold is still asked for, so the class refuses
        // it at once instead of every round deferring a sweep that no room could ever admit.
        let class_holds_working_set = RESTORE_STATE_WORKING_BYTES <= bulk.capacity_bytes;
        if class_holds_working_set && room < RESTORE_STATE_WORKING_BYTES {
            debug!(
                room,
                working_set = RESTORE_STATE_WORKING_BYTES,
                "restore checkpoint maintenance deferred until bulk memory has room for its \
                 working set"
            );
            return Ok(None);
        }
        match executor.try_reserve(MemoryClass::Bulk, RESTORE_STATE_WORKING_BYTES) {
            Ok(charge) => Ok(Some(charge)),
            // Other bulk work took the room between the read and the charge.
            Err(refusal)
                if matches!(
                    refusal.current_context(),
                    AdmissionError::BudgetExhausted { .. }
                ) =>
            {
                debug!(
                    working_set = RESTORE_STATE_WORKING_BYTES,
                    "restore checkpoint maintenance deferred until bulk memory has room for its \
                     working set"
                );
                Ok(None)
            }
            Err(refusal) => Err(refusal),
        }
    }

    /// Starts `upload`, the upload of `checkpoint`, in this node's state store.
    pub(in crate::application) async fn begin_restored_checkpoint(
        &self,
        upload: &RestoredUploadIdentity,
        checkpoint: RestoredRuntimeState,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let charge = self.restore_working_set(&upload.domain).await?;
        let coordination = upload.upload.clone();
        let authority = upload.authority.clone();
        let start = self
            .run_upload_step(upload, charge, move |runtime, cancellation| {
                runtime.begin_restored_checkpoint(
                    coordination,
                    &authority,
                    checkpoint,
                    cancellation,
                )
            })
            .await?;
        match start {
            UploadStart::Started => Ok(()),
            UploadStart::AlreadyPublished => Err(failed(
                &upload.domain,
                "the installation of this restored checkpoint is already published",
            )),
        }
    }

    /// Appends `chunk`, which another node sent, to `upload`'s checkpoint in this node's state store.
    pub(in crate::application) async fn append_restored_chunk(
        &self,
        upload: &RestoredUploadIdentity,
        offset: u64,
        chunk: Vec<u8>,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let executor = self.inner.runtime.executor();
        let chunk = executor
            .charge_owned(MemoryClass::Bulk, chunk)
            .await
            .change_context_lazy(|| installation_failure(&upload.domain))?;
        let owned = upload.clone();
        // The chunk is charged above, and its write takes nothing else.
        let charge = executor.charge_nothing(MemoryClass::Bulk);
        self.run_upload_step(upload, charge, move |runtime, _cancellation| {
            runtime.append_restored_chunk(&owned, offset, chunk.as_ref())
        })
        .await
    }

    /// Appends `bytes`, which one of this node's staged files holds, to `upload`'s checkpoint in
    /// this node's state store, from `offset` of the checkpoint on.
    pub(in crate::application) async fn append_staged_bytes(
        &self,
        upload: &RestoredUploadIdentity,
        offset: u64,
        bytes: StagedBytes,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let charge = self.restore_working_set(&upload.domain).await?;
        let service = self.clone();
        let owned = upload.clone();
        self.inner
            .runtime
            .executor()
            .run_blocking(charge, move |_charge, cancellation| {
                service.copy_staged_bytes(&owned, offset, &bytes, cancellation)
            })
            .await
            .change_context_lazy(|| installation_failure(&upload.domain))?
    }

    /// Copies `bytes` chunk by chunk. The installation's grant is checked for each of them, so
    /// neither the applied cluster state nor another writer of the store waits for more than one.
    fn copy_staged_bytes(
        &self,
        upload: &RestoredUploadIdentity,
        offset: u64,
        bytes: &StagedBytes,
        cancellation: &Cancellation,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let failure = || installation_failure(&upload.domain);
        let mut reader = bytes
            .file
            .open_at(bytes.position)
            .change_context_lazy(failure)?;
        let mut chunk = vec![0; RESTORE_STATE_CHUNK_BYTES];
        let whole: u64 = RESTORE_STATE_CHUNK_BYTES.arch_into();
        let mut offset = offset;
        let mut left = bytes.length;
        while left > 0 {
            let length = left.min(whole);
            let size = usize::try_from(length).verified("a bounded chunk fits the address space");
            reader
                .read_exact(&mut chunk[..size])
                .change_context_lazy(failure)?;
            self.under_installation(upload, cancellation, |runtime| {
                runtime.append_restored_chunk(upload, offset, &chunk[..size])
            })?;
            offset = offset
                .checked_add(length)
                .verified("the store took a chunk that lies within the checkpoint");
            left = left
                .checked_sub(length)
                .verified("a chunk takes no more than the bytes that are left");
        }
        Ok(())
    }

    /// Completes `upload` in this node's state store.
    pub(in crate::application) async fn finish_restored_checkpoint(
        &self,
        upload: &RestoredUploadIdentity,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let charge = self.restore_working_set(&upload.domain).await?;
        let owned = upload.clone();
        self.run_upload_step(upload, charge, move |runtime, _cancellation| {
            runtime.finish_restored_checkpoint(&owned)
        })
        .await
    }

    /// The working set of one restore storage job.
    async fn restore_working_set(
        &self,
        domain: &DomainName,
    ) -> Result<Reservation, Report<RemoteOperationFailure>> {
        self.inner
            .runtime
            .executor()
            .reserve(MemoryClass::Bulk, RESTORE_STATE_WORKING_BYTES)
            .await
            .change_context_lazy(|| installation_failure(domain))
    }

    /// Runs `step` of `upload` in one storage job charged with `charge`.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "each caller supplies one bounded storage step of its upload")
    )]
    async fn run_upload_step<T: Send + 'static>(
        &self,
        upload: &RestoredUploadIdentity,
        charge: Reservation,
        step: impl FnOnce(&Runtime, &Cancellation) -> Result<T, Report<BackupStateCaptureError>>
        + Send
        + 'static,
    ) -> Result<T, Report<RemoteOperationFailure>> {
        let service = self.clone();
        let owned = upload.clone();
        self.inner
            .runtime
            .executor()
            .run_blocking(charge, move |_charge, cancellation| {
                service
                    .under_installation(&owned, cancellation, |runtime| step(runtime, cancellation))
            })
            .await
            .change_context_lazy(|| installation_failure(&upload.domain))?
    }

    /// Runs `step` while the grant of `upload`'s installation stands: the applied cluster state
    /// cannot withdraw it before the step ends.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "each caller supplies one bounded storage step of its upload")
    )]
    fn under_installation<T>(
        &self,
        upload: &RestoredUploadIdentity,
        cancellation: &Cancellation,
        step: impl FnOnce(&Runtime) -> Result<T, Report<BackupStateCaptureError>>,
    ) -> Result<T, Report<RemoteOperationFailure>> {
        let failure = || installation_failure(&upload.domain);
        cancellation.check().change_context_lazy(failure)?;
        self.inner
            .consensus
            .with_restore_state_installation(&upload.domain, &upload.authority, || {
                step(&self.inner.runtime)
            })
            .change_context_lazy(failure)?
            .change_context_lazy(failure)
    }

    pub(in crate::application) async fn publish_restored_state_generation(
        &self,
        domain: &DomainName,
        authority: &RestoreStateAuthority,
        inventory: RestoreStateInventory,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let charge = self.restore_working_set(domain).await?;
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_restore_state_publication_if_armed(domain, &authority.leader)
            .await;
        let domain_owned = domain.clone();
        let authority = authority.clone();
        let service = self.clone();
        self.inner
            .runtime
            .executor()
            .run_blocking(charge, move |_charge, cancellation| {
                cancellation
                    .check()
                    .change_context_lazy(|| installation_failure(&domain_owned))?;
                let publication = service.inner.consensus.with_restore_state_installation(
                    &domain_owned,
                    &authority,
                    || {
                        service.inner.runtime.publish_restored_domain_state(
                            &domain_owned,
                            &authority,
                            inventory,
                            cancellation,
                        )
                    },
                );
                let state = match publication {
                    Ok(state) => state,
                    Err(error) => {
                        #[cfg(feature = "testing")]
                        service
                            .inner
                            .runtime
                            .mark_restore_state_publication_refused(
                                &domain_owned,
                                &authority.leader,
                            );
                        return Err(error.change_context(failure_context(
                            &domain_owned,
                            "restore state publication was refused",
                        )));
                    }
                };
                state.change_context_lazy(|| installation_failure(&domain_owned))
            })
            .await
            .change_context_lazy(|| installation_failure(domain))?
    }
}

fn installation_failure(domain: &DomainName) -> RemoteOperationFailure {
    failure_context(domain, "restore state installation failed")
}

#[cfg(all(
    test,
    feature = "testing",
    not(any(feature = "shuttle", feature = "loom"))
))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "restore_storage_tests.rs"]
mod tests;
