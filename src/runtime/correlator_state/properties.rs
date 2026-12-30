//! Generated evidence for the saved copies of a correlator branch: everything its waiting records
//! hold survives one, and stored bytes that are none are refused.
//!
//! Layer: harness.
//! - **Owns.** The complete oracle of a copy's round trip, and what opening a damaged copy or
//!   arbitrary bytes may end in.
//! - **Depends on.** The generated correlators, the production publisher and the copy's writer.
//! - **Must not know.** The state store, or what a branch does with a record that waits again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "generates correlator branches only for property tests"
    )
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::CheckpointLineage;

use super::{
    cases::{
        Branch, Correlator, Waiting, assert_copy_room_returned, generated_executor, staging_in,
    },
    *,
};
use crate::runtime::snapshot_staging::LaidOutCheckpoint as _;

/// A branch of a generated correlator that published the records its arrivals left waiting.
struct PublishedBranch {
    correlator: Correlator,
    executor: Executor,
    incarnation: u64,
    publication: Arc<ReplicatedCorrelatorState>,
    branch: Branch,
}

impl PublishedBranch {
    /// A branch that continues its publications at a generated revision. Up to six times records
    /// arrived and waited, or a partner arrived for some that did.
    async fn generated(arbitrary: &mut Arbitrary<'_>) -> Self {
        let correlator = Correlator::generated(arbitrary);
        let executor = generated_executor(arbitrary.entropy());
        let incarnation = arbitrary.entropy().any_u64();
        let before = arbitrary.entropy().up_to(u64::MAX - 1);
        let empty = PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(1),
            lsm: before,
            payload: ReplicatedCorrelatorState::empty_copy(before, &executor)
                .assured("an empty copy encodes"),
        };
        let publication = correlator
            .publication(1, Some(empty), &executor)
            .assured("an empty copy opens");
        let mut branch = correlator
            .branch(&publication, incarnation, &executor)
            .await
            .assured("a branch continues from an empty copy");
        let events = arbitrary.entropy().count(6);
        for _ in 0..events {
            if arbitrary.entropy().flag() && branch.state.waiting_records() > 0 {
                correlator.generated_pair(arbitrary, &mut branch);
            } else {
                branch.wait(correlator.generated_arrival(arbitrary));
            }
        }
        branch.publish();
        Self {
            correlator,
            executor,
            incarnation,
            publication,
            branch,
        }
    }

    /// The copy the branch published, whole.
    async fn copy(&self) -> PersistedRuntimeStateEntry {
        self.publication
            .snapshot_after(None, &self.executor)
            .await
            .assured("every generated record fits a section")
            .verified("a publication always has a current revision")
    }

    /// The copy at `revision` of the records that wait in `branch` now, whole.
    async fn copy_at(&self, revision: u64, branch: &mut Branch) -> Vec<u8> {
        let (left, right) = branch.state.held_snapshots();
        let records = WaitingRecords {
            incarnation: self.incarnation,
            left,
            right,
            layout: self.correlator.layout.clone(),
        };
        let copy = SavedCopy::of(&records, revision, &self.correlator.branch, None)
            .await
            .assured("records that waited in a copy have its shape");
        let (payload, _charge) = copy
            .encode(&self.executor)
            .await
            .assured("records that fitted a copy's sections fit them again");
        payload
    }

    /// The branch as the next owner run continues it from `payload`, which its store holds at
    /// `revision`, or none when the copy is refused, which must name a reason of the stored bytes.
    async fn opened(&self, payload: Vec<u8>, revision: u64) -> Option<Branch> {
        let entry = PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(1),
            lsm: revision,
            payload,
        };
        let publication = match self.correlator.publication(2, Some(entry), &self.executor) {
            Ok(publication) => publication,
            Err(refused) => {
                assert_names_the_bytes(&refused);
                return None;
            }
        };
        match self
            .correlator
            .branch(&publication, self.incarnation, &self.executor)
            .await
        {
            Ok(branch) => Some(branch),
            Err(refused) => {
                assert_names_the_bytes(&refused);
                None
            }
        }
    }

    /// Asserts that `payload`, stored at `revision`, is refused for a reason of its bytes, or
    /// opens as a branch whose own copy opens as the branch it was taken of.
    async fn assert_refused_or_canonical(&self, payload: Vec<u8>, revision: u64) {
        let Some(mut opened) = self.opened(payload, revision).await else {
            return;
        };
        if opened.state.waiting_records() == 0 {
            // The copy holds no record, or those of another lifetime of the branch.
            return;
        }
        let copy = self.copy_at(revision, &mut opened).await;
        let mut again = self
            .opened(copy.clone(), revision)
            .await
            .verified("the copy was just taken of a running branch");
        Waiting::of(&mut again).assert_restored(&Waiting::of(&mut opened));
        assert_eq!(self.copy_at(revision, &mut again).await, copy);
    }
}

/// Asserts that `refused` names what is wrong with stored bytes, and nothing about saving them.
fn assert_names_the_bytes(refused: &Report<CorrelatorSnapshotError>) {
    // A damaged header can declare more rows than the node's state-read memory could ever hold,
    // which is refused before a section is opened.
    assert!(
        matches!(
            refused.current_context(),
            CorrelatorSnapshotError::Decode { .. }
                | CorrelatorSnapshotError::Invalid { .. }
                | CorrelatorSnapshotError::Admission
        ),
        "{refused:?}"
    );
}

/// `payload` damaged once at a generated place: a flipped bit, a cut, appended bytes, or a
/// four-byte little-endian length overwritten with a boundary value.
fn damaged(arbitrary: &mut Arbitrary<'_>, mut payload: Vec<u8>) -> Vec<u8> {
    let length = u32::try_from(payload.len()).assured("a generated copy is far below 4 GiB");
    let place = arbitrary.entropy().up_to(u64::from(length));
    let place = usize::try_from(place).verified("a place at most the copy's length");
    match arbitrary.entropy().byte() % 4 {
        0 => {
            let bit = arbitrary.entropy().byte() % 8;
            if let Some(byte) = payload.get_mut(place) {
                *byte ^= 1_u8 << bit;
            }
        }
        1 => payload.truncate(place),
        2 => {
            for _ in 0..arbitrary.entropy().count(16) {
                payload.push(arbitrary.entropy().byte());
            }
        }
        _ => {
            let value = arbitrary.entropy().pick([0, 1, length, u32::MAX]);
            for (slot, byte) in payload.iter_mut().skip(place).zip(value.to_le_bytes()) {
                *slot = byte;
            }
        }
    }
    payload
}

/// Runs `check` on a runtime of its own.
fn with_runtime(check: impl Future<Output = ()>) {
    nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("a property runtime opens")
        .block_on(check);
}

/// A copy written whole and one written in pieces are the same bytes. The server that opens them
/// has every waiting record back: its side and its place among the others, its row with both
/// watermarks, its key, its arrival time and what it observed, bit for bit, under a root of its
/// own. What it saves of them is the copy it opened, and nothing stays counted or reserved once
/// the branches are gone.
#[test]
fn bolero_saved_copies_restore_every_waiting_record() {
    bolero::check!()
        .with_iterations(96)
        .with_max_len(2048)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            with_runtime(async {
                let mut published = PublishedBranch::generated(&mut arbitrary).await;
                let saved = Waiting::of(&mut published.branch);
                let copy = published.copy().await;
                match &published.publication.generations.load().value {
                    Some(PublishedCorrelatorRecords::Live(records)) => {
                        let branch = &published.correlator.branch;
                        let whole = SavedCopy::of(records, copy.lsm, branch, None)
                            .await
                            .assured("the records were just saved whole");
                        let directory = tempfile::tempdir().assured("the staging directory opens");
                        let staging = staging_in(&directory, &published.executor);
                        let planned = whole
                            .plan(&published.executor)
                            .await
                            .assured("a generated copy lays out");
                        let mut writer = staging
                            .reserve(planned.bound())
                            .await
                            .assured("a generated copy fits the staging quota")
                            .open()
                            .await
                            .assured("the staging file opens");
                        crate::runtime::snapshot_staging::LaidOutCheckpoint::write_into(
                            &planned,
                            &mut writer,
                            &published.executor,
                        )
                        .await
                        .assured("the planned copy writes");
                        let staged = writer
                            .finish_written(&published.executor)
                            .await
                            .assured("the staged copy finishes");
                        let staged = std::fs::read(staged.path()).assured("the staged copy reads");
                        assert_eq!(staged, copy.payload, "a copy has one form");
                    }
                    Some(PublishedCorrelatorRecords::Sealed(_)) => {
                        panic!("a branch that published holds its own records")
                    }
                    None => assert_eq!(saved.records(), 0, "only an empty branch has no copy"),
                }

                let mut restored = published
                    .opened(copy.payload.clone(), copy.lsm)
                    .await
                    .assured("a saved copy opens");
                Waiting::of(&mut restored).assert_restored(&saved);
                assert_eq!(restored.tracker.outstanding(), saved.records());
                if saved.records() > 0 {
                    assert_eq!(
                        published.copy_at(copy.lsm, &mut restored).await,
                        copy.payload,
                        "the restored branch saves the copy it opened"
                    );
                }

                let executor = published.executor.clone();
                drop((restored, saved, published));
                assert_copy_room_returned(&executor, 0);
                assert_eq!(executor.held_memory().report().total_bytes, 0);
            });
        });
}

/// A copy damaged once, and arbitrary bytes behind the bytes every copy opens with, are refused
/// for a reason of the stored bytes, without a record, a root or a reservation left behind, or
/// open as a branch whose own copy opens as that branch.
#[test]
fn bolero_malformed_saved_copies_are_refused_whole() {
    bolero::check!()
        .with_iterations(192)
        .with_max_len(4096)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            with_runtime(async {
                let published = PublishedBranch::generated(&mut arbitrary).await;
                let copy = published.copy().await;
                let mut framed = copy.payload[..8].to_vec();
                framed.extend_from_slice(bytes);
                let damaged = damaged(&mut arbitrary, copy.payload);
                let data_before = published.executor.data_memory().total_bytes;
                published
                    .assert_refused_or_canonical(damaged, copy.lsm)
                    .await;
                published
                    .assert_refused_or_canonical(framed, copy.lsm)
                    .await;
                assert_copy_room_returned(&published.executor, data_before);
            });
        });
}
