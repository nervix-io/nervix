//! The measurement of unpublished restore staging a store keeps between the changes to it.
//!
//! Layer: test harness.
//! - **Owns.** Histories of staging, staging that fails its digest, staging cut short, retried
//!   staging, uploads that take their steps between one another, reclamation, publication and
//!   reopening over a few domains and generations, and the comparison of the measurement the store
//!   kept with one taken afresh after every step.
//! - **Depends on.** The production store with its uploads, publication and reclamation, and a
//!   temporary database.
//! - **Must not know.** What a checkpoint holds, how consensus retains a generation, or which
//!   transport delivered the bytes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_interconnect::backup::RestoreStateInventory;
use nervix_models::{CoordinationIdentity, SettingDefinition as _};
use nonzero_ext::nonzero;

use super::{
    super::restored_uploads::{RestoredUploadIdentity, UploadStart},
    tests::{assert_kept_measurement_is_exact, authority, store},
    *,
};
use crate::runtime::RestoreStagingMaxBytes;

/// The domains a history stages into. Two are enough for one restore to stage beside the
/// generation another one left unpublished.
const DOMAINS: [&str; 2] = ["alpha", "beta"];

/// The entities a history stages checkpoints for within one domain.
const ENTITIES: [&str; 2] = ["source", "emitter"];

/// The newest generation a history stages or publishes.
const GENERATIONS: u64 = 3;

/// One staged checkpoint: the domain and entity that place it, and the generation it belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct StagedCheckpoint {
    domain: usize,
    entity: usize,
    generation: u64,
}

impl StagedCheckpoint {
    fn generated(arbitrary: &mut Arbitrary<'_>) -> Self {
        Self {
            domain: arbitrary.entropy().index(nonzero!(2_usize)),
            entity: arbitrary.entropy().index(nonzero!(2_usize)),
            generation: arbitrary.entropy().between(1..=GENERATIONS),
        }
    }

    fn placement(self) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse(DOMAINS[self.domain]).assured("the test domain is valid"),
            kind: ModelKind::Ingestor,
            identifier: ModelName::parse(ENTITIES[self.entity]).assured("the test entity is valid"),
            state: RuntimeState::KafkaOffset,
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        }
    }
}

/// Up to two whole chunks and a partial one, of one repeated byte.
fn generated_payload(arbitrary: &mut Arbitrary<'_>) -> Vec<u8> {
    let whole_chunks = usize::try_from(arbitrary.entropy().up_to(2))
        .assured("at most two chunks fit the address space");
    let tail = usize::try_from(arbitrary.entropy().up_to(64)).assured("a short tail fits usize");
    vec![arbitrary.entropy().byte(); whole_chunks * RESTORE_STATE_CHUNK_BYTES + tail]
}

/// The description of a checkpoint that holds `payload`.
///
/// Non-security BLAKE3: names the content of the test payload.
fn described(payload: &[u8]) -> CheckpointMetadata {
    CheckpointMetadata {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 1,
        length: u64::try_from(payload.len()).assured("a bounded test payload fits u64"),
        digest: *blake3::hash(payload).as_bytes(),
    }
}

/// An upload a history has in progress, and how much of its checkpoint the store took.
struct StagedUpload {
    identity: RestoredUploadIdentity,
    checkpoint: StagedCheckpoint,
    payload: Vec<u8>,
    sent: usize,
}

/// How one attempt at staging a checkpoint ends.
#[derive(Debug, Clone, Copy)]
enum StagingEnd {
    /// Every chunk arrives and their digest matches.
    Complete,
    /// Every chunk arrives, and the digest the checkpoint declared is another stream's.
    WrongDigest,
    /// The storage job is cancelled at this cancellation check.
    CutShortAt(u64),
}

/// A history's store and what the history expects of it.
struct History {
    store: Option<RuntimeStateStore>,
    directory: tempfile::TempDir,
    /// What it has staged completely and not yet published, by checkpoint.
    staged: BTreeMap<StagedCheckpoint, u64>,
    /// The upload each domain has in progress.
    uploads: BTreeMap<usize, StagedUpload>,
    /// The generation each domain published last.
    published: BTreeMap<usize, u64>,
    /// How many uploads the history started.
    started: u64,
}

impl History {
    fn new() -> Self {
        let directory =
            tempfile::tempdir().assured("the test host provides a writable temporary directory");
        let opened = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        Self {
            store: Some(opened),
            directory,
            staged: BTreeMap::new(),
            uploads: BTreeMap::new(),
            published: BTreeMap::new(),
            started: 0,
        }
    }

    fn store(&self) -> &RuntimeStateStore {
        self.store
            .as_ref()
            .assured("a history holds its store between its steps")
    }

    /// Whether the store takes `checkpoint`: its domain published neither that generation nor a
    /// newer one.
    fn takes(&self, checkpoint: StagedCheckpoint) -> bool {
        match self.published.get(&checkpoint.domain) {
            Some(published) => checkpoint.generation > *published,
            None => true,
        }
    }

    /// Stage one checkpoint in one go, which ends the upload its domain had in progress.
    fn stage(&mut self, arbitrary: &mut Arbitrary<'_>) {
        let checkpoint = StagedCheckpoint::generated(arbitrary);
        let payload = generated_payload(arbitrary);
        let end = match arbitrary.entropy().index(nonzero!(4_usize)) {
            0 => StagingEnd::WrongDigest,
            1 => StagingEnd::CutShortAt(arbitrary.entropy().up_to(4)),
            _ => StagingEnd::Complete,
        };
        let mut metadata = described(&payload);
        if let StagingEnd::WrongDigest = end {
            metadata.digest = [0xA5; 32];
        }
        let mut checks = 0_u64;
        let staged = self.store().stage_restored_checkpoint(
            &authority(checkpoint.generation),
            &checkpoint.placement(),
            metadata,
            payload.as_slice(),
            || {
                checks += 1;
                if let StagingEnd::CutShortAt(at) = end
                    && checks > at
                {
                    return Err(Report::new(RuntimePersistenceError::Cancelled));
                }
                Ok(())
            },
        );
        if let StagingEnd::CutShortAt(0) = end {
            // Cancelled before it touched anything.
            return;
        }
        if !self.takes(checkpoint) {
            return;
        }
        // An attempt ends its domain's upload and removes what an earlier attempt at the same
        // checkpoint left, whether or not it then completes.
        self.uploads.remove(&checkpoint.domain);
        self.staged.remove(&checkpoint);
        if staged.is_ok() {
            self.staged.insert(checkpoint, metadata.length);
        }
    }

    /// Start the upload of one checkpoint, which ends the one its domain had in progress.
    fn begin_upload(&mut self, arbitrary: &mut Arbitrary<'_>) {
        let checkpoint = StagedCheckpoint::generated(arbitrary);
        let payload = generated_payload(arbitrary);
        let authority = authority(checkpoint.generation);
        let placement = checkpoint.placement();
        self.started += 1;
        let identity = RestoredUploadIdentity {
            upload: CoordinationIdentity::new(authority.leader.clone(), 1, self.started),
            domain: placement.domain.clone(),
            authority,
        };
        let start = self.store().begin_restored_checkpoint(
            identity.upload.clone(),
            &identity.authority,
            &placement,
            described(&payload),
            || Ok(()),
        );
        if !self.takes(checkpoint) {
            assert!(
                !matches!(start, Ok(UploadStart::Started)),
                "a published or superseded generation takes no upload"
            );
            return;
        }
        let start = start.assured("a checkpoint within the allowance is admitted");
        assert_eq!(start, UploadStart::Started);
        self.staged.remove(&checkpoint);
        self.uploads.insert(
            checkpoint.domain,
            StagedUpload {
                identity,
                checkpoint,
                payload,
                sent: 0,
            },
        );
    }

    /// Take the next step of one domain's upload: send its next chunk, or complete it once every
    /// byte arrived. One chunk in four arrives a byte short, which ends the upload.
    fn advance_upload(&mut self, arbitrary: &mut Arbitrary<'_>) {
        let domain = arbitrary.entropy().index(nonzero!(2_usize));
        let Some(mut upload) = self.uploads.remove(&domain) else {
            return;
        };
        let store = self.store();
        if upload.sent == upload.payload.len() {
            store
                .finish_restored_checkpoint(&upload.identity)
                .assured("an upload whose every byte arrived completes");
            let length = described(&upload.payload).length;
            self.staged.insert(upload.checkpoint, length);
            return;
        }
        let end = upload
            .payload
            .len()
            .min(upload.sent + RESTORE_STATE_CHUNK_BYTES);
        let chunk = &upload.payload[upload.sent..end];
        let offset = u64::try_from(upload.sent).assured("a bounded test payload fits u64");
        if arbitrary.entropy().index(nonzero!(4_usize)) == 3 {
            let refused = store.append_restored_chunk(&upload.identity, offset, &chunk[1..]);
            assert!(refused.is_err(), "a chunk that lost a byte is refused");
            return;
        }
        store
            .append_restored_chunk(&upload.identity, offset, chunk)
            .assured("an admitted upload takes its next chunk");
        upload.sent = end;
        self.uploads.insert(domain, upload);
    }

    /// End one domain's upload, as the end of its coordinator's run does.
    fn end_upload(&mut self, arbitrary: &mut Arbitrary<'_>) {
        let domain = arbitrary.entropy().index(nonzero!(2_usize));
        if let Some(upload) = self.uploads.remove(&domain) {
            self.store().end_restored_upload(&upload.identity);
        }
    }

    /// Reclaim the chunk sets the store announced since the last time.
    fn reclaim_released(&mut self) {
        let released = self.store().staging_signals().take().released;
        self.store()
            .reclaim_released_copies(&released, || Ok(()))
            .assured("released chunk sets are reclaimed");
    }

    /// Run one sweep that retains every unpublished generation or none of them.
    fn sweep(&mut self, arbitrary: &mut Arbitrary<'_>) {
        let retain = arbitrary.entropy().flag();
        let swept = self
            .store()
            .reclaim_restore_staging(|_, _| retain, || Ok(()));
        swept.assured("a sweep completes");
        if !retain {
            self.staged.clear();
            self.uploads.clear();
        }
    }

    /// Publish one generation of one domain with the inventory this history staged for it.
    fn publish(&mut self, arbitrary: &mut Arbitrary<'_>) {
        let domain = arbitrary.entropy().index(nonzero!(2_usize));
        let generation = arbitrary.entropy().between(1..=GENERATIONS);
        let mut inventory = RestoreStateInventory::default();
        for (checkpoint, length) in &self.staged {
            if checkpoint.domain == domain && checkpoint.generation == generation {
                inventory.checkpoints += 1;
                inventory.payload_bytes += length;
            }
        }
        let name = DomainName::parse(DOMAINS[domain]).assured("the test domain is valid");
        let published = self.store().publish_restored_state(
            &name,
            &authority(generation),
            inventory,
            || Ok(()),
        );
        let newest = self.published.get(&domain).copied();
        if newest.is_some_and(|newest| newest > generation) {
            assert!(
                published.is_err(),
                "a superseded generation never publishes"
            );
            return;
        }
        // Whether or not the inventory matches, an installation that publishes has no upload in
        // progress any more.
        self.uploads.remove(&domain);
        if newest == Some(generation) {
            // Publishing it again selects nothing new.
            return;
        }
        published.assured("everything the uploads completed publishes");
        self.published.insert(domain, generation);
        // Publication selects this generation and removes what it supersedes.
        self.staged.retain(|checkpoint, _| {
            checkpoint.domain != domain || checkpoint.generation > generation
        });
    }

    /// Close the store and open its database again, as a restarted node does. No upload survives.
    fn reopen(&mut self) {
        drop(self.store.take());
        self.uploads.clear();
        self.store = Some(store(
            self.directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        ));
    }

    /// The measurement the store answers admission and sweeps with is the one a fresh read of
    /// every staged entry gives, and its uploads in progress are the ones this history left so.
    fn assert_store_keeps_account(&self, step: &str) {
        let store = self.store();
        let answered = store
            .staged_usage(&mut || Ok(()))
            .assured("the store answers with its staging usage");
        let measured = store
            .measure_staged_usage(&mut || Ok(()))
            .assured("the staged entries are measurable");
        assert_eq!(
            answered, measured,
            "after {step}, the store answers with a measurement that a fresh one contradicts"
        );
        let mut in_progress = Vec::new();
        for upload in self.uploads.values() {
            in_progress.push(upload.identity.clone());
        }
        assert_eq!(
            store.restored_uploads_in_progress(),
            in_progress,
            "after {step}, a domain has another upload in progress"
        );
    }

    /// Whatever the history left unpublished, a sweep that retains nothing removes: it ends every
    /// upload and leaves no key behind.
    fn assert_everything_is_reclaimable(&self) {
        let store = self.store();
        let swept = store
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("the last sweep completes");
        assert_eq!(swept.staged_keys, 0);
        assert_eq!(swept.staged_bytes, 0);
        assert_eq!(store.restored_uploads_in_progress(), []);
        assert_kept_measurement_is_exact(store);
    }
}

/// After any history of staging, failed and cut-short staging, retries, uploads whose steps
/// alternate, ended uploads, reclamation, publication and reopening, the measurement a store kept is
/// the one a fresh read of every staged entry gives. Admission and sweeps answer from the kept one,
/// so a write or a removal that left it standing without accounting for itself would admit against,
/// and report, usage the store does not have. Everything a domain's uploads completed publishes.
#[test]
fn bolero_a_kept_staging_measurement_equals_a_fresh_one_after_any_history() {
    bolero::check!()
        .with_iterations(96)
        .with_max_len(128)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let mut history = History::new();
            let steps = arbitrary.entropy().count(16);
            for _ in 0..steps {
                let step = match arbitrary.entropy().index(nonzero!(14_usize)) {
                    0 => {
                        history.sweep(&mut arbitrary);
                        "a sweep"
                    }
                    1 => {
                        history.publish(&mut arbitrary);
                        "a publication"
                    }
                    2 => {
                        history.reopen();
                        "reopening"
                    }
                    3 => {
                        history.end_upload(&mut arbitrary);
                        "the end of an upload"
                    }
                    4 => {
                        history.reclaim_released();
                        "the reclamation of released chunks"
                    }
                    5 | 6 => {
                        history.begin_upload(&mut arbitrary);
                        "the start of an upload"
                    }
                    7..=10 => {
                        history.advance_upload(&mut arbitrary);
                        "a step of an upload"
                    }
                    _ => {
                        history.stage(&mut arbitrary);
                        "staging"
                    }
                };
                history.assert_store_keeps_account(step);
            }
            history.assert_everything_is_reclaimable();
        });
}
