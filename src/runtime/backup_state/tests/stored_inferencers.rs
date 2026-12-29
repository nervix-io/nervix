//! Which stored copy of an inferencer branch a backup cut archives, and at which revision.

use nervix_models::InferencerModelFingerprint;

use super::*;
use crate::{
    inferencer_state_snapshot::{BranchSnapshot, Snapshot, TensorSnapshot},
    runtime::{CapturedInferencer, string_branch_key},
};

/// More than the frame of one tensor of two values takes.
const SNAPSHOT_BYTES: u64 = 4096;

/// The copy a branch published at `revision`, whose tensor holds two values.
async fn published_copy(runtime: &Runtime, incarnation: u64, revision: u64) -> Vec<u8> {
    in_storage_job(runtime, move |cancellation| {
        Snapshot {
            revision,
            branch: Some(BranchSnapshot {
                incarnation,
                tensors: vec![TensorSnapshot {
                    shape: vec![2],
                    values: std::borrow::Cow::Owned(vec![1.5, -2.0]),
                }],
            }),
        }
        .encode(SNAPSHOT_BYTES, cancellation)
        .assured("two values fit the snapshot")
    })
    .await
}

/// A unit can store the copy of a branch it took over under a later revision than the one the
/// branch published it at. A cut archives the branch at the revision the unit stores, which is the
/// one the branch goes on from.
#[nervix_primitives::test]
async fn a_cut_archives_a_taken_over_branch_at_the_revision_its_unit_stores() {
    let dir = tempfile::tempdir().assured("state directory opens");
    let runtime = persisted_runtime(dir.path());
    let store = store_of(&runtime);
    let domain = DomainName::parse("orders").assured("domain is valid");
    let processor = ModelName::parse("running").assured("processor is valid");
    schedule(&runtime, &domain, ModelKind::Inferencer, &processor);
    let lifecycle = lifecycle_of(&domain, ModelKind::Inferencer, &processor);
    store
        .publish_sealed_snapshot(
            &lifecycle,
            9,
            &encode_branch_lru_snapshot(&[branch("beta", 3)], None).assured("lifecycle encodes"),
        )
        .assured("lifecycle persists");
    store
        .publish_sealed_snapshot(
            &RuntimeStatePlacement {
                state: RuntimeState::Inferencer {
                    schema: SchemaFingerprint::from_digest([4; 32]),
                    model: InferencerModelFingerprint::from_digest([5; 32]),
                },
                branch_key: string_branch_key("tenant", "beta"),
                ..lifecycle
            },
            51,
            &published_copy(&runtime, 3, 50).await,
        )
        .assured("the copy persists under the later revision");

    let mut captured = capture(
        &runtime,
        &domain,
        primaries([NodeRef::new(ModelKind::Inferencer, processor)]),
    )
    .await
    .assured("the cut lists the stored copy");
    let state = captured
        .branch_states
        .pop()
        .assured("the cut takes the branch its lifecycle names");
    assert!(captured.branch_states.is_empty());
    let checkpoint = match state.state {
        CapturedBranchStateKind::StoredInferencer(checkpoint) => checkpoint,
        _ => panic!("a stopped domain's cut takes the stored copy"),
    };
    let room = runtime
        .snapshot_staging()
        .reserve(checkpoint.stored_bytes())
        .await
        .assured("the staging area holds the stored copy");
    let stored = CapturedInferencer::stored(checkpoint, room, runtime.executor(), SNAPSHOT_BYTES)
        .await
        .assured("the copy was published before the revision it is stored under")
        .assured("the copy holds the branch's tensor");
    let mut volume = runtime.snapshot_staging().volume();
    let written = stored
        .write_values(&mut volume, runtime.executor(), 8, SNAPSHOT_BYTES)
        .await
        .assured("the archive takes the branch's tensor");
    assert_eq!(written.part.length, 8);
    assert_eq!(written.result.shapes, [vec![2]]);
    assert_eq!(written.result.incarnation, 3);
    assert_eq!(written.result.revision, 51);
    runtime.shutdown().await;
}
