//! The staging room a restore's upload takes.
//!
//! Layer: test harness.
//! - **Owns.** An archive uploaded while the leader's staging area is full.
//! - **Depends on.** The restore's own intake and the runtime's staging area.
//! - **Must not know.** What an archive holds or how a restore applies it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::{num::NonZeroU64, time::Duration};

use arch_into::ArchInto as _;
use bytes::Bytes;
use futures_util::stream;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ArchiveDigest, RestoreArchive};
use nervix_primitives::time::timeout;
use nervix_recovery::Discarded as _;

use super::archives::{RestoreStreamPart, StagingOutcome};
use crate::{
    application::test_fixtures::{TestService, build_test_service_inner},
    runtime::Runtime,
};

/// How long a test watches work that must not end while the staging room it needs is held. The
/// room is released only afterwards, so a loaded host can never fail the watch.
const HELD_BACK: Duration = Duration::from_millis(250);

/// How long a test waits for work nothing holds back any more.
const PROGRESS: Duration = Duration::from_secs(20);

/// A restore whose archive finds the staging area full waits for room before it reads a byte of
/// the archive, and stages it once a file that held the room has ended.
#[nervix_primitives::test]
async fn an_uploaded_archive_waits_for_staging_room() {
    let runtime = Runtime::with_staging_area(1, None);
    let (test_service, _consensus) = build_test_service_inner(false, None, runtime.clone()).await;
    let TestService {
        service,
        registry: _registry,
        path,
    } = test_service;
    let archive = Bytes::from_static(b"an archive in one chunk");
    let declared = RestoreArchive {
        total_bytes: NonZeroU64::new(archive.len().arch_into())
            .assured("the test archive has bytes"),
        digest: ArchiveDigest::from_bytes(*blake3::hash(&archive).as_bytes()),
    };
    let held = runtime
        .snapshot_staging()
        .stage(1)
        .await
        .assured("an empty staging area has room for one file");
    let parts = stream::iter([Ok::<_, &'static str>(RestoreStreamPart::Chunk(
        archive.clone(),
    ))]);

    let mut upload = Box::pin(service.stage_restore_stream(declared, parts));
    if let Ok(ended) = timeout(HELD_BACK, &mut upload).await {
        let ended = match ended {
            StagingOutcome::Staged(_) => "it was staged".to_string(),
            StagingOutcome::Refused(refusal) => format!("it was refused: {refusal}"),
            StagingOutcome::Transport(error) => format!("its transport failed: {error}"),
        };
        panic!("an upload must wait while the staging area is full, but {ended}");
    }
    drop(held);
    let staged = timeout(PROGRESS, upload)
        .await
        .expect("the upload goes on once the staging area has room");
    let StagingOutcome::Staged(staged) = staged else {
        panic!("the declared archive is staged");
    };
    assert_eq!(
        std::fs::read(staged.path()).assured("the staged archive reads"),
        archive
    );
    drop(staged);
    drop(service);
    std::fs::remove_dir_all(&path).discarded("the throwaway test database may already be gone");
}
