//! Under which revision a node files a copy it took over, when it stored more of the same placement
//! while the copy was on its way.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that the copy is filed after everything the placement stored, whole and with
//!   the bytes it was described with, and that it keeps its revision where that is after everything
//!   already.
//! - **Depends on.** The held copies and the receive of one runtime over a state store in a
//!   directory of its own.
//! - **Must not know.** What stored more of the placement, or who takes the copy over.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{CheckpointLineage, ModelKind, SchemaFingerprint, Unit};

use super::*;
use crate::runtime::{
    RESTORE_STATE_CHUNK_BYTES, RuntimeState,
    test_fixtures::{domain, named, string_branch_key},
};

/// The revision a copy has as it arrives.
const RECEIVED: u64 = 3;

/// The unit that took a branch over, on a node whose store also has the copy it took over.
struct Claimant {
    runtime: Runtime,
    _directory: tempfile::TempDir,
}

impl Claimant {
    fn new() -> Self {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .assured("a new state directory opens");
        let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
            .assured("the test's state store opens");
        Self {
            runtime,
            _directory: directory,
        }
    }

    fn store(&self) -> &RuntimeStateStore {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the runtime was started over a state store")
    }

    /// The state of the test's branch in partition `partition`.
    fn placement(partition: u32) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: CheckpointLineage::new(0).into(),
            domain: domain("claims"),
            state: RuntimeState::Deduplicator {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Deduplicator,
            identifier: named("seen"),
            unit: Unit::partition(partition),
            branch_key: string_branch_key("tenant", "beta"),
        }
    }

    fn holder() -> RuntimeStatePlacement {
        Self::placement(1)
    }

    fn own() -> RuntimeStatePlacement {
        Self::placement(5)
    }

    /// Stores `payload` as revision `lsm` of `placement`.
    fn store_copy(&self, placement: &RuntimeStatePlacement, lsm: u64, payload: &[u8]) {
        self.store()
            .persist_latest_snapshot(placement, lsm, payload)
            .assured("the state store takes every write of the test");
    }

    /// Receives the copy the holder left as revision [`RECEIVED`], for the claimant's placement.
    async fn receive(&self) -> ReceivedCopy {
        let copy = self
            .store()
            .selected_copy(&Self::holder())
            .assured("the state store reads what it holds")
            .assured("the holder left a copy");
        self.runtime
            .receive_in_process(&Self::own(), CheckpointSource::stored(copy))
            .await
            .assured("the copy arrives whole")
    }
}

/// A copy gets its revision as its receive begins. What the placement stores until the copy is
/// whole must not count as newer than it, for this node or for a replica. A copy that has to be
/// filed anew leaves nothing of its first form behind.
#[nervix_primitives::test]
async fn a_copy_is_filed_after_everything_its_placement_stored_meanwhile() {
    struct Case {
        stored_meanwhile: Option<u64>,
        filed: u64,
    }
    for (length, chunks) in [(13, 0), (RESTORE_STATE_CHUNK_BYTES + 13, 2)] {
        for case in [
            Case {
                stored_meanwhile: None,
                filed: RECEIVED,
            },
            Case {
                stored_meanwhile: Some(2),
                filed: RECEIVED,
            },
            Case {
                stored_meanwhile: Some(RECEIVED),
                filed: 4,
            },
            Case {
                stored_meanwhile: Some(50),
                filed: 51,
            },
        ] {
            nervix_primitives::task::consume_budget().await;
            let claimant = Claimant::new();
            let taken_over = vec![7; length];
            claimant.store_copy(&Claimant::holder(), RECEIVED, &taken_over);
            let received = claimant.receive().await;
            if let Some(lsm) = case.stored_meanwhile {
                claimant.store_copy(&Claimant::own(), lsm, b"stored meanwhile");
            }

            let filed = claimant
                .runtime
                .file_after_stored(received)
                .await
                .assured("the state store reads and takes every copy of the test");
            filed
                .install_replacing()
                .await
                .assured("the state store takes every write of the test");

            let installed = claimant
                .store()
                .latest_snapshot(&Claimant::own())
                .assured("the state store reads what it holds")
                .assured("the copy was installed");
            assert_eq!(installed.lsm, case.filed);
            assert!(
                installed.payload == taken_over,
                "the installed copy has other bytes than the one that was taken over"
            );
            assert_eq!(
                claimant.store().chunks_after_a_sweep(),
                2 * chunks,
                "the store has the holder's copy and the installed one"
            );
        }
    }
}
