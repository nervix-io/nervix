//! The restored checkpoint each domain takes in, one chunk at a time.
//!
//! Layer: infrastructure.
//! - **Owns.** The one upload a domain has in progress, its admission, its bounded chunk writes, the
//!   check of its length and digest, and the receipt that completes it.
//! - **Depends on.** The installation barrier, the holds on chunk sets, the staging allowance and
//!   generation storage.
//! - **Must not know.** Consensus authority grants, interconnect messages or archive layouts.
//!
//! A restore installs the checkpoints of a domain one after another, so a domain has at most one
//! upload in progress. Its chunks go straight into the invisible namespace of its generation, held
//! until a header selects them. An upload that ends without finishing releases them, and the
//! maintenance reclaims them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "restored checkpoints are written by admitted restore storage jobs"
    )
)]

use std::collections::BTreeMap;

use nervix_models::{CoordinationIdentity, LocalDatabaseOperation, RestoreStateAuthority};

use super::{backup::StagedRestoreCheckpoint, generation::*, maintenance::StagedUsage, *};

/// One upload of a restored checkpoint: the identity its coordinator gave it, and the installation
/// it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RestoredUploadIdentity {
    pub(crate) upload: CoordinationIdentity,
    pub(crate) domain: DomainName,
    pub(crate) authority: RestoreStateAuthority,
}

/// What came of starting an upload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UploadStart {
    /// The upload takes its chunks.
    Started,
    /// The installation is published already, so nothing changes it any more.
    AlreadyPublished,
}

/// An upload between two of its steps.
struct RestoredUpload {
    /// Keeps the chunks written so far until the upload ends.
    held: HeldCopy,
    placement_key: Vec<u8>,
    header: Vec<u8>,
    receipt: Vec<u8>,
    /// How much of the checkpoint its chunks hold.
    written: u64,
    /// Non-security BLAKE3: checks the received bytes against the checkpoint's description.
    hasher: Box<blake3::Hasher>,
    /// What the upload was admitted with and has not written yet.
    unwritten: StagedUsage,
}

impl RestoredUpload {
    /// The length the next chunk has: a whole chunk, unless it is the checkpoint's last. Zero once
    /// every byte arrived.
    fn next_chunk_bytes(&self) -> usize {
        let left = self
            .held
            .length()
            .checked_sub(self.written)
            .assured("an upload takes no more than its checkpoint's length");
        let whole = u64::try_from(RESTORE_STATE_CHUNK_BYTES).verified("the chunk policy fits u64");
        usize::try_from(left.min(whole)).verified("a bounded chunk fits the address space")
    }

    /// What a chunk of `length` bytes and its key add to the staged entries.
    fn chunk_footprint(&self, length: u64) -> StagedUsage {
        let key_bytes = self
            .placement_key
            .len()
            .checked_add(CHUNK_COORDINATE_BYTES)
            .assured("a bounded placement key leaves room for its chunk coordinates");
        let key_bytes = u64::try_from(key_bytes).verified("bounded keys fit u64");
        StagedUsage {
            bytes: key_bytes
                .checked_add(length)
                .assured("one chunk and its key fit u64"),
            keys: 1,
        }
    }
}

/// The upload one domain has in progress.
struct RegisteredUpload {
    identity: RestoredUploadIdentity,
    /// Absent while one of the upload's steps writes, which holds the installation barrier.
    upload: Option<RestoredUpload>,
}

/// The uploads in progress, at most one of each domain.
///
/// Every step of an upload, every admission, publication and sweep runs under the installation
/// barrier. Only the end of a coordinator's run ends an upload without it, so that whoever finds the
/// run ended waits for no storage. A step that writes meanwhile finds its upload gone and lets go of
/// it.
#[derive(Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a step of an upload takes it out while it writes and puts it back, and a \
                  publication, a sweep or the end of its coordinator's run ends it",
        key = "one node's state store",
        bound = "one guard for one lookup, take, return or removal; no guard across a database \
                 call or await; one entry for each domain a restore installs"
    )
)]
pub(super) struct RestoredUploads {
    in_progress: nervix_primitives::sync::blocking::Mutex<BTreeMap<DomainName, RegisteredUpload>>,
}

impl RestoredUploads {
    /// Registers `upload` as the one its domain has in progress.
    fn begin(&self, identity: RestoredUploadIdentity, upload: RestoredUpload) {
        let registered = RegisteredUpload {
            identity,
            upload: Some(upload),
        };
        let domain = registered.identity.domain.clone();
        let earlier = self.in_progress.lock().insert(domain, registered);
        drop(earlier);
    }

    /// Takes the upload `identity` names for one of its steps, which puts it back or ends it.
    fn take(
        &self,
        identity: &RestoredUploadIdentity,
    ) -> error_stack::Result<RestoredUpload, RuntimePersistenceError> {
        let mut in_progress = self.in_progress.lock();
        let taken = match in_progress.get_mut(&identity.domain) {
            Some(registered) if registered.identity == *identity => registered.upload.take(),
            Some(_) | None => None,
        };
        taken.ok_or_else(|| Report::new(RuntimePersistenceError::RestoredUploadNotInProgress))
    }

    /// Puts back the upload a step took. Gives it back when it ended meanwhile.
    fn put_back(
        &self,
        identity: &RestoredUploadIdentity,
        upload: RestoredUpload,
    ) -> Option<RestoredUpload> {
        let mut in_progress = self.in_progress.lock();
        match in_progress.get_mut(&identity.domain) {
            Some(registered) if registered.identity == *identity => {
                registered.upload.replace(upload)
            }
            Some(_) | None => Some(upload),
        }
    }

    /// Ends the upload `identity` names. Returns whether it was in progress.
    fn end(&self, identity: &RestoredUploadIdentity) -> bool {
        let mut in_progress = self.in_progress.lock();
        let registered = in_progress
            .get(&identity.domain)
            .is_some_and(|registered| registered.identity == *identity);
        if !registered {
            return false;
        }
        let ended = in_progress.remove(&identity.domain);
        drop(in_progress);
        drop(ended);
        true
    }

    /// Ends whichever upload `domain` has in progress.
    pub(super) fn end_in(&self, domain: &DomainName) {
        let ended = self.in_progress.lock().remove(domain);
        drop(ended);
    }

    /// Ends every upload whose domain and generation `retains` lets go.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the sweep's caller supplies an immutable retention view that takes no lock"
        )
    )]
    pub(super) fn end_unretained(&self, retains: &impl Fn(&DomainName, u64) -> bool) {
        let ended: Vec<_> = self
            .in_progress
            .lock()
            .extract_if(.., |domain, registered| {
                !retains(domain, registered.identity.authority.generation)
            })
            .collect();
        drop(ended);
    }

    /// What the uploads in progress were admitted with and have not written yet. Runs under the
    /// installation barrier, so every step that took one has put it back.
    pub(super) fn unwritten(&self) -> error_stack::Result<StagedUsage, RuntimePersistenceError> {
        let mut unwritten = StagedUsage::default();
        for registered in self.in_progress.lock().values() {
            if let Some(upload) = &registered.upload {
                unwritten = unwritten.with(upload.unwritten)?;
            }
        }
        Ok(unwritten)
    }

    fn identities(&self) -> Vec<RestoredUploadIdentity> {
        let in_progress = self.in_progress.lock();
        in_progress
            .values()
            .map(|registered| registered.identity.clone())
            .collect()
    }
}

impl RuntimeStateStore {
    /// Starts the upload `upload` of the checkpoint of `placement` that `metadata` describes, for
    /// the installation `authority` names, and ends whichever upload the domain still had in
    /// progress.
    ///
    /// The checkpoint is admitted against the staging allowance with everything it is going to
    /// write, so an upload that started is never refused for room. What an earlier attempt at it
    /// left is removed. The active namespace stays unchanged until the installation is published.
    ///
    /// Non-security BLAKE3: starts the check of restored checkpoint bytes; restore authority is
    /// separate.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted storage owner checks cancellation between bounded removals"
        )
    )]
    pub(in crate::runtime) fn begin_restored_checkpoint(
        &self,
        upload: CoordinationIdentity,
        authority: &RestoreStateAuthority,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        mut check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<UploadStart, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let begun = writer.with_installation(|| {
            check()?;
            if self.has_published(&placement.domain, authority)? {
                return Ok(UploadStart::AlreadyPublished);
            }
            self.restored_uploads.end_in(&placement.domain);
            let namespace = StateNamespace::Restored(authority.generation);
            let placement_key = namespace.key(placement)?;
            let header = StoredCheckpoint::Segmented(metadata).encode()?;
            let receipt = rkyv::to_bytes::<rkyv::rancor::Error>(&StagedRestoreCheckpoint {
                authority: authority.clone(),
                metadata,
            })
            .change_context(RuntimePersistenceError::EncodeState)?;
            if receipt.len() > RESTORE_STATE_CHUNK_BYTES {
                return Err(Report::new(
                    RuntimePersistenceError::CheckpointPlacementTooLarge,
                ));
            }
            self.remove_staged_attempt(&placement_key, &mut check)?;
            let admitted = self.admit_restore_checkpoint(
                &placement_key,
                metadata,
                header.len(),
                receipt.len(),
                &mut check,
            )?;
            // Held before the first chunk, so no sweep takes the chunks of an upload in progress.
            let held = writer.hold_in(namespace, placement, metadata)?;
            self.restored_uploads.begin(
                RestoredUploadIdentity {
                    upload,
                    domain: placement.domain.clone(),
                    authority: authority.clone(),
                },
                RestoredUpload {
                    held,
                    placement_key,
                    header,
                    receipt: receipt.to_vec(),
                    written: 0,
                    hasher: Box::new(blake3::Hasher::new()),
                    unwritten: admitted,
                },
            );
            Ok(UploadStart::Started)
        });
        if begun.is_err() {
            // The earlier attempt may be gone, or gone in part.
            self.staging_signals.sweep_owed();
        }
        begun
    }

    /// Removes whatever an earlier attempt at the checkpoint under `placement_key` left, its receipt
    /// first: a receipt never outlives the bytes it names.
    fn remove_staged_attempt(
        &self,
        placement_key: &[u8],
        check: &mut impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        if !self.holds_staged_attempt(placement_key)? {
            return Ok(());
        }
        // Nothing tells how much of it there is.
        self.restore_staging_usage.forget();
        for whole in [&self.restore_staging, &self.latest] {
            whole
                .remove(placement_key)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                .change_context(RuntimePersistenceError::WriteValue)?;
        }
        let mut entries = placement_key.to_vec();
        entries.push(0);
        for prefixed in [&self.lsm_index, &self.checkpoint_chunks] {
            remove_bounded(
                &self.failures,
                &self.db,
                prefixed,
                &entries,
                |_| Ok(true),
                check,
            )?;
        }
        Ok(())
    }

    /// Writes `chunk`, the bytes of `upload`'s checkpoint from `offset` on: a whole chunk, unless it
    /// is the checkpoint's last. A chunk that does not follow the one before, and one that cannot be
    /// written, ends the upload.
    pub(in crate::runtime) fn append_restored_chunk(
        &self,
        upload: &RestoredUploadIdentity,
        offset: u64,
        chunk: &[u8],
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let _installation = self.replica_installs.lock();
        let mut taken = self.restored_uploads.take(upload)?;
        let ended = match self.write_restored_chunk(&mut taken, offset, chunk) {
            Ok(()) => {
                let Some(ended) = self.restored_uploads.put_back(upload, taken) else {
                    return Ok(());
                };
                drop(ended);
                Report::new(RuntimePersistenceError::RestoredUploadNotInProgress)
            }
            Err(error) => {
                self.restored_uploads.end(upload);
                drop(taken);
                error
            }
        };
        // The chunks were released above, so the sweep that measures them away follows their
        // reclamation.
        self.staging_signals.sweep_owed();
        Err(ended)
    }

    fn write_restored_chunk(
        &self,
        upload: &mut RestoredUpload,
        offset: u64,
        chunk: &[u8],
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        if offset != upload.written || chunk.is_empty() || chunk.len() != upload.next_chunk_bytes()
        {
            return Err(Report::new(
                RuntimePersistenceError::InvalidCheckpointChunks,
            ));
        }
        let length = u64::try_from(chunk.len()).verified("a bounded chunk fits u64");
        let added = upload.chunk_footprint(length);
        self.restore_staging_usage.adding(added, || {
            copies::write_chunk(
                &self.failures,
                &self.checkpoint_chunks,
                upload.held.chunk_prefix(),
                offset,
                chunk,
            )
        })?;
        upload.hasher.update(chunk);
        upload.written = upload
            .written
            .checked_add(length)
            .assured("a chunk lies within its checkpoint's length");
        upload.unwritten = upload.unwritten.without(added);
        Ok(())
    }

    /// Completes `upload` once every byte arrived and their digest matches: its header and its
    /// receipt are committed together. The upload is over either way.
    pub(in crate::runtime) fn finish_restored_checkpoint(
        &self,
        upload: &RestoredUploadIdentity,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let finished = {
            let _installation = self.replica_installs.lock();
            let taken = self.restored_uploads.take(upload)?;
            let finished = self.complete_restored_checkpoint(taken);
            self.restored_uploads.end(upload);
            finished
        };
        // Whatever the outcome, what the restore namespaces hold changed: a whole sweep is owed.
        self.staging_signals.sweep_owed();
        finished
    }

    fn complete_restored_checkpoint(
        &self,
        upload: RestoredUpload,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        // The hold lasts until the header selects the chunks.
        let RestoredUpload {
            held,
            placement_key,
            header,
            receipt,
            written,
            hasher,
            unwritten,
        } = upload;
        let metadata = held.metadata();
        if written != metadata.length || hasher.finalize().as_bytes() != &metadata.digest {
            return Err(Report::new(
                RuntimePersistenceError::InvalidCheckpointChunks,
            ));
        }
        // What the admission counted beside the chunks is exactly the keys and values written here.
        self.restore_staging_usage.adding(unwritten, || {
            let mut batch = self.db.batch();
            batch.insert(&self.latest, placement_key.clone(), header);
            batch.insert(
                &self.lsm_index,
                revision_index_key(&placement_key, metadata.revision()),
                placement_key.clone(),
            );
            batch.insert(&self.restore_staging, placement_key, receipt);
            self.commit(batch)
        })
    }

    /// The uploads in progress.
    pub(in crate::runtime) fn restored_uploads_in_progress(&self) -> Vec<RestoredUploadIdentity> {
        self.restored_uploads.identities()
    }

    /// Ends `upload` if it is still in progress, because nothing can continue it. This touches
    /// nothing of the database: the maintenance reclaims the chunks it wrote.
    pub(in crate::runtime) fn end_restored_upload(&self, upload: &RestoredUploadIdentity) {
        if self.restored_uploads.end(upload) {
            self.staging_signals.sweep_owed();
        }
    }

    /// Stages one whole checkpoint through the steps of its upload, for owner tests. `payload` may
    /// hold less than `metadata` describes, which is an upload that finishes too early.
    #[cfg(test)]
    pub(in crate::runtime) fn stage_restored_checkpoint(
        &self,
        authority: &RestoreStateAuthority,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        payload: &[u8],
        check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let chunks = payload.chunks(RESTORE_STATE_CHUNK_BYTES);
        self.stage_restored_chunks(authority, placement, metadata, chunks, check)
    }

    /// Stages the checkpoint `chunks` make up, as [`Self::stage_restored_checkpoint`] does.
    #[cfg(test)]
    pub(super) fn stage_restored_chunks<'c>(
        &self,
        authority: &RestoreStateAuthority,
        placement: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
        chunks: impl Iterator<Item = &'c [u8]>,
        mut check: impl FnMut() -> error_stack::Result<(), RuntimePersistenceError>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let upload = RestoredUploadIdentity {
            upload: CoordinationIdentity::new(authority.leader.clone(), 1, 1),
            domain: placement.domain.clone(),
            authority: authority.clone(),
        };
        let start = self.begin_restored_checkpoint(
            upload.upload.clone(),
            authority,
            placement,
            metadata,
            &mut check,
        )?;
        match start {
            UploadStart::AlreadyPublished => return Ok(()),
            UploadStart::Started => {}
        }
        let mut offset = 0_u64;
        for chunk in chunks {
            if let Err(cancelled) = check() {
                self.end_restored_upload(&upload);
                return Err(cancelled);
            }
            self.append_restored_chunk(&upload, offset, chunk)?;
            offset += u64::try_from(chunk.len()).verified("one chunk fits u64");
        }
        if let Err(cancelled) = check() {
            self.end_restored_upload(&upload);
            return Err(cancelled);
        }
        self.finish_restored_checkpoint(&upload)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "restored_uploads_tests.rs"]
pub(super) mod tests;
