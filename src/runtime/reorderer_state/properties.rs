//! Properties of a stored reorderer copy.
//!
//! Layer: harness.
//! - **Owns.** That a copy restores everything a branch held, however it was encoded, and that a
//!   damaged copy fails typed or opens as a copy a branch could have published.
//! - **Depends on.** The copy's production encoders and its opening, and the generated held rows.
//! - **Must not know.** Which branch publishes a copy, or where a node keeps it.

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};

use super::{
    fixture::{HeldRowsFixture, assert_same_rows, generated_executor, staging},
    *,
};
use crate::runtime::{
    snapshot_staging::{LaidOutCheckpoint as _, written_in_order},
    window_state::tests::damaged,
};

fn property_runtime() -> nervix_primitives::runtime::Runtime {
    nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("a property runtime opens")
}

/// A copy restores every row a branch held, bit for bit: its values, watermarks, received time,
/// arrival sequence and typed order key, the rows and the flush deadline of every route, the
/// branch's lifetime and its next arrival sequence. The copy a node encodes in memory and the one
/// it writes part by part restore the same rows, and a generation of one portion is the same bytes
/// either way. A copy written part by part is the same in a file as in the order a save without a
/// file writes it, and never outgrows the room worked out before any of it was encoded. A copy
/// opens only at the revision it was published at.
#[test]
fn bolero_reorderer_copies_restore_every_held_row_and_route() {
    let scalar = HeldRowsFixture::scalar();
    let nested = HeldRowsFixture::nested();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(4096)
        .for_each(|bytes: &[u8]| {
            let runtime = property_runtime();
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let fixture = if arbitrary.entropy().flag() {
                &nested
            } else {
                &scalar
            };
            let executor = generated_executor(arbitrary.entropy());
            let (_directory, staging) = staging(&executor);
            let revision = arbitrary.entropy().any_u64();
            let held = fixture.generated(&mut arbitrary);
            runtime.block_on(async {
                let chosen = ReordererCopy::of(Some(&held), revision, &executor)
                    .await
                    .assured("a bounded generated branch encodes")
                    .into_bytes(&executor)
                    .await;
                let portions = HeldPortion::of(&held, &executor)
                    .assured("every generated batch agrees with its order");
                let one_portion = portions.len() <= 1;
                let planned = PlannedCopy::of(&held, revision, portions, &executor)
                    .await
                    .assured("a bounded generated branch is laid out");
                let mut file = staging
                    .stage(planned.bound())
                    .await
                    .assured("a bounded generated branch fits the staging area");
                planned
                    .write_into(&mut file, &executor)
                    .await
                    .assured("a bounded generated branch is written within its bound");
                let file = file
                    .finish_written(&executor)
                    .await
                    .assured("the file is complete");
                let staged = std::fs::read(file.path()).assured("the file reads");
                assert_eq!(
                    written_in_order(&planned, &executor).await,
                    staged,
                    "a save without a file writes the file's bytes"
                );
                if one_portion {
                    assert_eq!(
                        staged, chosen,
                        "the parts of one portion are its encoding in memory"
                    );
                }
                for payload in [&chosen, &staged] {
                    let restored = restore::open(payload, revision, &fixture.schemas, &executor)
                        .await
                        .assured("a copy opens")
                        .assured("the branch had not ended");
                    assert_same_rows(&restored, &held);
                }
                let other = restore::open(&chosen, revision ^ 1, &fixture.schemas, &executor)
                    .await
                    .expect_err("a copy is refused at another revision");
                assert_eq!(
                    *other.current_context(),
                    ReordererSnapshotError::Invalid {
                        issue: ReordererSnapshotIssue::Revision
                    }
                );
            });
            assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        });
}

/// A copy damaged once, and arbitrary bytes behind the copy's magic, either fail to open with the
/// copy's typed failure, or open as rows whose own copy opens and encodes to the same bytes again.
#[test]
fn bolero_malformed_reorderer_copies_fail_typed() {
    let scalar = HeldRowsFixture::scalar();
    let nested = HeldRowsFixture::nested();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|bytes: &[u8]| {
            let runtime = property_runtime();
            let executor = Executor::default();
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let fixture = if arbitrary.entropy().flag() {
                &nested
            } else {
                &scalar
            };
            let revision = arbitrary.entropy().up_to(3);
            let ended = arbitrary.entropy().byte() % 8 == 7;
            let held = fixture.generated(&mut arbitrary);
            runtime.block_on(async {
                let held = if ended { None } else { Some(&held) };
                let payload = ReordererCopy::of(held, revision, &executor)
                    .await
                    .assured("a bounded generated branch encodes")
                    .into_bytes(&executor)
                    .await;
                let mut framed = payload[..REORDERER_MAGIC_BYTES].to_vec();
                framed.extend_from_slice(bytes);
                let copies = MalformedCopies {
                    fixture,
                    revision,
                    executor: &executor,
                };
                copies
                    .assert_opens_typed_or_canonically(&damaged(&mut arbitrary, payload))
                    .await;
                copies.assert_opens_typed_or_canonically(&framed).await;
            });
            assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        });
}

/// The bytes of a copy ahead of its header's length, which name it as a reorderer's.
const REORDERER_MAGIC_BYTES: usize = 8;

/// Opens copies a branch may not have published.
struct MalformedCopies<'a> {
    fixture: &'a HeldRowsFixture,
    revision: u64,
    executor: &'a Executor,
}

impl MalformedCopies<'_> {
    async fn open(&self, payload: &[u8]) -> SnapshotResult<Option<ReordererGeneration>> {
        restore::open(payload, self.revision, &self.fixture.schemas, self.executor).await
    }

    async fn encoded(&self, generation: Option<&ReordererGeneration>) -> Vec<u8> {
        ReordererCopy::of(generation, self.revision, self.executor)
            .await
            .assured("rows a copy opened encode again")
            .into_bytes(self.executor)
            .await
    }

    async fn assert_opens_typed_or_canonically(&self, payload: &[u8]) {
        let restored = match self.open(payload).await {
            Ok(restored) => restored,
            Err(report) => {
                // A damaged container can declare more rows than the node's state-read memory could
                // ever hold, which is refused before the rows are opened.
                assert!(
                    matches!(
                        report.current_context(),
                        ReordererSnapshotError::Decode { .. }
                            | ReordererSnapshotError::Invalid { .. }
                            | ReordererSnapshotError::Admission
                    ),
                    "{report:?}"
                );
                return;
            }
        };
        let encoded = self.encoded(restored.as_ref()).await;
        let reopened = self
            .open(&encoded)
            .await
            .assured("the copy of opened rows opens");
        assert_eq!(reopened.is_some(), restored.is_some());
        if let (Some(reopened), Some(restored)) = (&reopened, &restored) {
            assert_same_rows(reopened, restored);
        }
        assert_eq!(self.encoded(reopened.as_ref()).await, encoded);
    }
}
