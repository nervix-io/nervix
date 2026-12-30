//! Uploads of restored checkpoints: what ends one, and what an ended one leaves behind.
//!
//! Layer: test harness.
//! - **Owns.** Uploads that send a chunk out of turn, that a newer upload, a publication, a sweep or
//!   the end of their coordinator's run ends, and that share the staging allowance.
//! - **Depends on.** The production store, its maintenance and a temporary database.
//! - **Must not know.** Consensus grants, interconnect messages or archive layouts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::backup::RestoreStateInventory;
use nervix_models::SettingDefinition as _;

use super::{
    super::maintenance::tests::{
        assert_kept_measurement_is_exact, authority, observe, placement, store,
    },
    *,
};
use crate::runtime::RestoreStagingMaxBytes;

/// One checkpoint a test uploads step by step.
struct UploadedCheckpoint {
    upload: RestoredUploadIdentity,
    placement: RuntimeStatePlacement,
    payload: Vec<u8>,
}

impl UploadedCheckpoint {
    /// The checkpoint of `entity` in `domain` that holds `payload`, uploaded into `generation` as
    /// its coordinator's upload number `sequence`.
    fn new(sequence: u64, domain: &str, entity: &str, generation: u64, payload: Vec<u8>) -> Self {
        let mut placement = placement(domain);
        placement.identifier = ModelName::parse(entity).assured("the test entity is valid");
        let authority = authority(generation);
        Self {
            upload: RestoredUploadIdentity {
                upload: CoordinationIdentity::new(authority.leader.clone(), 1, sequence),
                domain: placement.domain.clone(),
                authority,
            },
            placement,
            payload,
        }
    }

    /// Non-security BLAKE3: describes the test payload as its coordinator describes it.
    fn metadata(&self) -> CheckpointMetadata {
        CheckpointMetadata {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 3,
            length: u64::try_from(self.payload.len()).verified("test payload fits u64"),
            digest: *blake3::hash(&self.payload).as_bytes(),
        }
    }

    fn inventory(&self) -> RestoreStateInventory {
        RestoreStateInventory {
            checkpoints: 1,
            payload_bytes: self.metadata().length,
        }
    }

    fn begin(
        &self,
        store: &RuntimeStateStore,
    ) -> error_stack::Result<UploadStart, RuntimePersistenceError> {
        store.begin_restored_checkpoint(
            self.upload.upload.clone(),
            &self.upload.authority,
            &self.placement,
            self.metadata(),
            || Ok(()),
        )
    }

    /// Starts the upload and sends its first `chunks` chunks.
    fn begin_with(&self, store: &RuntimeStateStore, chunks: usize) {
        let start = self.begin(store).assured("the upload starts");
        assert_eq!(start, UploadStart::Started);
        for index in 0..chunks {
            self.append(store, index)
                .assured("the next chunk is written");
        }
    }

    /// Sends the chunk at `index` of the checkpoint.
    fn append(
        &self,
        store: &RuntimeStateStore,
        index: usize,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let start = index * RESTORE_STATE_CHUNK_BYTES;
        let end = self.payload.len().min(start + RESTORE_STATE_CHUNK_BYTES);
        let offset = u64::try_from(start).verified("test payload fits u64");
        store.append_restored_chunk(&self.upload, offset, &self.payload[start..end])
    }

    fn finish(
        &self,
        store: &RuntimeStateStore,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        store.finish_restored_checkpoint(&self.upload)
    }

    /// The upload takes no further step, because it is no longer the one its domain has in
    /// progress.
    fn assert_is_over(&self, store: &RuntimeStateStore) {
        for refused in [self.append(store, 0), self.finish(store)] {
            let Err(error) = refused else {
                panic!("an upload that ended takes no further step");
            };
            assert!(
                matches!(
                    error.current_context(),
                    RuntimePersistenceError::RestoredUploadNotInProgress
                ),
                "{error:#}"
            );
        }
    }
}

fn default_store(directory: &tempfile::TempDir) -> RuntimeStateStore {
    store(
        directory.path(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
    )
}

/// Reclaims the chunk sets the store announced, as a maintenance round does before its sweep.
fn reclaim_released(store: &RuntimeStateStore) {
    let released = store.staging_signals().take().released;
    store
        .reclaim_released_copies(&released, || Ok(()))
        .assured("the released chunk sets are reclaimed");
    assert_kept_measurement_is_exact(store);
}

/// A chunk that is not the next one of its checkpoint, or not as long as the store keeps it, ends
/// its upload. The chunks before it go back to the maintenance.
#[test]
fn a_chunk_that_does_not_continue_its_checkpoint_ends_its_upload() {
    struct Refused {
        what: &'static str,
        /// How many chunks arrived before it.
        arrived: usize,
        offset: usize,
        length: usize,
    }

    let whole = RESTORE_STATE_CHUNK_BYTES;
    let payload = vec![7; whole * 2 + 5];
    for refused in [
        Refused {
            what: "one byte more than a chunk holds",
            arrived: 1,
            offset: whole,
            length: whole + 1,
        },
        Refused {
            what: "an empty chunk",
            arrived: 1,
            offset: whole,
            length: 0,
        },
        Refused {
            what: "less than a whole chunk before the last one",
            arrived: 1,
            offset: whole,
            length: 5,
        },
        Refused {
            what: "a chunk that skips the one before it",
            arrived: 1,
            offset: whole * 2,
            length: 5,
        },
        Refused {
            what: "a chunk that arrived already",
            arrived: 1,
            offset: 0,
            length: whole,
        },
        Refused {
            what: "a byte more than the checkpoint holds",
            arrived: 3,
            offset: whole * 2 + 5,
            length: 1,
        },
    ] {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = default_store(&directory);
        let checkpoint = UploadedCheckpoint::new(1, "orders", "source", 19, payload.clone());
        checkpoint.begin_with(&store, refused.arrived);
        let offset = u64::try_from(refused.offset).verified("test payload fits u64");

        let Err(error) =
            store.append_restored_chunk(&checkpoint.upload, offset, &vec![7; refused.length])
        else {
            panic!("{} is refused", refused.what);
        };

        assert!(
            matches!(
                error.current_context(),
                RuntimePersistenceError::InvalidCheckpointChunks
            ),
            "{}: {error:#}",
            refused.what
        );
        checkpoint.assert_is_over(&store);
        assert_kept_measurement_is_exact(&store);
        reclaim_released(&store);
        assert_eq!(
            observe(&store).staged_keys,
            0,
            "{} leaves nothing once the maintenance reclaimed what arrived before it",
            refused.what
        );
    }
}

/// A domain has one upload in progress. A newer one ends it, and goes on while the maintenance
/// reclaims what the ended one wrote.
#[test]
fn a_newer_upload_ends_the_one_its_domain_had_in_progress() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = default_store(&directory);
    let whole = RESTORE_STATE_CHUNK_BYTES;
    let earlier = UploadedCheckpoint::new(1, "orders", "source", 19, vec![7; whole * 2]);
    let later = UploadedCheckpoint::new(2, "orders", "emitter", 19, vec![9; whole + 5]);
    earlier.begin_with(&store, 1);

    later.begin_with(&store, 1);

    earlier.assert_is_over(&store);
    assert_eq!(
        store.restored_uploads_in_progress(),
        std::slice::from_ref(&later.upload),
        "a step of the ended upload leaves the newer one alone"
    );
    assert_eq!(observe(&store).staged_keys, 2);
    reclaim_released(&store);
    assert_eq!(
        observe(&store).staged_keys,
        1,
        "the chunk of the upload in progress stays"
    );
    later.append(&store, 1).assured("the newer upload goes on");
    later.finish(&store).assured("the newer upload completes");
    assert_eq!(
        observe(&store).staged_keys,
        5,
        "two chunks, header, index and receipt"
    );
    assert_kept_measurement_is_exact(&store);
    store
        .publish_restored_state(
            &later.upload.domain,
            &later.upload.authority,
            later.inventory(),
            || Ok(()),
        )
        .assured("the newer upload's checkpoint publishes");
}

/// The end of a coordinator's run ends an upload without waiting for storage, so it can come while
/// a step writes. That step finds its upload gone and lets go of what it holds.
#[test]
fn an_upload_that_ends_while_a_step_writes_is_not_put_back() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = default_store(&directory);
    let payload = vec![7; RESTORE_STATE_CHUNK_BYTES * 2];
    let checkpoint = UploadedCheckpoint::new(1, "orders", "source", 19, payload);
    checkpoint.begin_with(&store, 1);
    let taken = store
        .restored_uploads
        .take(&checkpoint.upload)
        .assured("a step takes the upload");
    assert_eq!(
        store.restored_uploads_in_progress(),
        std::slice::from_ref(&checkpoint.upload),
        "an upload whose step writes is still in progress"
    );

    store.end_restored_upload(&checkpoint.upload);
    let ended = store.restored_uploads.put_back(&checkpoint.upload, taken);

    assert!(ended.is_some(), "the step gets its upload back to end it");
    assert_eq!(store.restored_uploads_in_progress(), []);
    drop(ended);
    checkpoint.assert_is_over(&store);
    reclaim_released(&store);
    assert_eq!(observe(&store).staged_keys, 0);
}

/// The end of a coordinator's run ends its upload while the restore that began it still applies.
/// Its chunks are reclaimed although a sweep keeps that restore's generation.
#[test]
fn the_end_of_a_coordinators_run_frees_what_its_upload_wrote() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = default_store(&directory);
    let payload = vec![7; RESTORE_STATE_CHUNK_BYTES * 2];
    let checkpoint = UploadedCheckpoint::new(1, "orders", "source", 19, payload);
    checkpoint.begin_with(&store, 2);

    store.end_restored_upload(&checkpoint.upload);

    checkpoint.assert_is_over(&store);
    let swept = store
        .reclaim_restore_staging(|_, _| true, || Ok(()))
        .assured("a sweep keeps the generation of a restore that applies");
    assert_eq!(swept.staged_keys, 2);
    reclaim_released(&store);
    assert_eq!(observe(&store).staged_keys, 0);
}

/// A sweep ends the upload into a generation nothing retains and reclaims it in the same pass. The
/// upload of a restore that applies goes on.
#[test]
fn a_sweep_ends_only_uploads_into_generations_nothing_retains() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = default_store(&directory);
    let payload = vec![7; RESTORE_STATE_CHUNK_BYTES + 5];
    let abandoned = UploadedCheckpoint::new(1, "orders", "source", 19, payload.clone());
    let applying = UploadedCheckpoint::new(2, "invoices", "source", 20, payload);
    abandoned.begin_with(&store, 1);
    applying.begin_with(&store, 1);

    let swept = store
        .reclaim_restore_staging(|domain, _| domain == &applying.upload.domain, || Ok(()))
        .assured("the sweep completes");

    assert_eq!(swept.staged_keys, 1, "only the applying restore's chunk");
    assert_kept_measurement_is_exact(&store);
    abandoned.assert_is_over(&store);
    applying
        .append(&store, 1)
        .assured("the retained upload goes on");
    applying
        .finish(&store)
        .assured("the retained upload completes");
    assert_eq!(observe(&store).staged_keys, 5);
}

/// Publishing an installation ends an upload that is still in progress in its domain: nothing
/// writes into a selected generation any more.
#[test]
fn a_publication_ends_the_upload_its_domain_has_in_progress() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = default_store(&directory);
    let payload = vec![7; RESTORE_STATE_CHUNK_BYTES * 2];
    let complete = UploadedCheckpoint::new(1, "orders", "source", 19, payload.clone());
    let left = UploadedCheckpoint::new(2, "orders", "emitter", 19, payload.clone());
    complete.begin_with(&store, 2);
    complete.finish(&store).assured("the upload completes");
    left.begin_with(&store, 1);

    store
        .publish_restored_state(
            &complete.upload.domain,
            &complete.upload.authority,
            complete.inventory(),
            || Ok(()),
        )
        .assured("the completed checkpoint publishes");

    left.assert_is_over(&store);
    reclaim_released(&store);
    assert_eq!(
        store.checkpoint_chunks.len().assured("chunk count reads"),
        2,
        "only the published checkpoint's chunks stay"
    );
    assert_eq!(
        store
            .latest_snapshot(&complete.placement)
            .assured("published state reads")
            .assured("published state exists")
            .payload,
        payload
    );
    let start = left
        .begin(&store)
        .assured("a published installation is recognized");
    assert_eq!(start, UploadStart::AlreadyPublished);
    assert_eq!(store.restored_uploads_in_progress(), []);
}

/// An upload is admitted with everything it is going to write, so the uploads of two domains never
/// pass the allowance together, however their chunks arrive. What the first one still writes counts
/// against the second.
#[test]
fn uploads_of_two_domains_share_the_staging_allowance() {
    let payload = vec![7; RESTORE_STATE_CHUNK_BYTES * 2 + 5];
    let first = UploadedCheckpoint::new(1, "orders", "source", 19, payload.clone());
    let second = UploadedCheckpoint::new(2, "invoices", "source", 20, payload);
    let [first_bytes, both_bytes] = {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = default_store(&directory);
        first.begin_with(&store, 3);
        first.finish(&store).assured("the upload completes");
        let first_bytes = observe(&store).staged_bytes;
        second.begin_with(&store, 3);
        second.finish(&store).assured("the upload completes");
        [first_bytes, observe(&store).staged_bytes]
    };

    let directory = tempfile::tempdir().assured("the test directory opens");
    let short = store(directory.path(), both_bytes - 1);
    first.begin_with(&short, 0);
    for arrived in 0..3 {
        let Err(error) = second.begin(&short) else {
            panic!("two uploads that need more than the allowance are not both admitted");
        };
        assert!(
            matches!(
                error.current_context(),
                RuntimePersistenceError::RestoreStagingQuota { limit, used, requested }
                    if *limit == both_bytes - 1
                        && *used == first_bytes
                        && *requested == both_bytes - first_bytes
            ),
            "after {arrived} chunks: {error:#}"
        );
        first
            .append(&short, arrived)
            .assured("an admitted upload is never refused for room");
    }
    first
        .finish(&short)
        .assured("the admitted upload completes");

    let directory = tempfile::tempdir().assured("the test directory opens");
    let enough = store(directory.path(), both_bytes);
    first.begin_with(&enough, 0);
    second.begin_with(&enough, 0);
    for chunk in 0..3 {
        for upload in [&first, &second] {
            upload
                .append(&enough, chunk)
                .assured("the uploads of two domains take their chunks in turn");
        }
    }
    for upload in [&second, &first] {
        upload.finish(&enough).assured("the upload completes");
    }
    assert_eq!(observe(&enough).staged_bytes, both_bytes);
    assert_kept_measurement_is_exact(&enough);
}

/// A checkpoint without a byte is complete as soon as its upload starts.
#[test]
fn an_empty_checkpoint_needs_no_chunk() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = default_store(&directory);
    let checkpoint = UploadedCheckpoint::new(1, "orders", "source", 19, Vec::new());
    checkpoint.begin_with(&store, 0);

    checkpoint
        .finish(&store)
        .assured("a checkpoint without a byte completes");

    assert_eq!(observe(&store).staged_keys, 3, "header, index and receipt");
    assert_kept_measurement_is_exact(&store);
    store
        .publish_restored_state(
            &checkpoint.upload.domain,
            &checkpoint.upload.authority,
            checkpoint.inventory(),
            || Ok(()),
        )
        .assured("the empty checkpoint publishes");
    let published = store
        .latest_snapshot(&checkpoint.placement)
        .assured("published state reads")
        .assured("published state exists");
    assert!(published.payload.is_empty());
}

/// The same uploads in a process whose deadlock detector is installed.
#[cfg(feature = "deloxide")]
pub(in crate::runtime::state_store) fn diagnostic_restored_uploads() {
    a_chunk_that_does_not_continue_its_checkpoint_ends_its_upload();
    a_newer_upload_ends_the_one_its_domain_had_in_progress();
    an_upload_that_ends_while_a_step_writes_is_not_put_back();
    the_end_of_a_coordinators_run_frees_what_its_upload_wrote();
    a_sweep_ends_only_uploads_into_generations_nothing_retains();
    a_publication_ends_the_upload_its_domain_has_in_progress();
    uploads_of_two_domains_share_the_staging_allowance();
    an_empty_checkpoint_needs_no_chunk();
}
