//! Owner tests for storage faults in the resource store's own files.
//!
//! Layer: harness.
//! - **Owns.** The evidence that a fault of the store's storage reaches the node's owner with the
//!   operation that failed, while refusals on healthy storage reach no owner.
//! - **Depends on.** The resource store, the node file boundary and its injected faults.
//! - **Must not know.** How the node's owner ends the node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "resource storage fault regressions")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_models::{ClusterNodeName, DomainName, ResourceId, ResourceName, Timestamp};
use nervix_primitives::sync::{StdArc, blocking::Mutex};
use tempfile::tempdir;

use super::{ResourceStore, ResourceStoreError, ResourceStoreLimits};
use crate::node_files::{NodeFile, NodeFileFault, NodeFileOperation, NodeFiles};

type Recorded = StdArc<Mutex<Vec<NodeFileFault>>>;

fn owned_store(root: &std::path::Path, limits: ResourceStoreLimits) -> (ResourceStore, Recorded) {
    let recorded: Recorded = StdArc::new(Mutex::new(Vec::new()));
    let sink = recorded.clone();
    let files = NodeFiles::owned_by(move |fault| sink.lock().push(fault));
    let store = ResourceStore::open_for_node(root, Executor::default(), limits, files)
        .assured("the fixture resource root is writable");
    (store, recorded)
}

fn version(number: u64) -> ResourceId {
    ResourceId::new(
        DomainName::parse("tenant").assured("the domain literal is a valid name"),
        ResourceName::parse("bundle").assured("the resource literal is a valid name"),
        number,
    )
}

async fn install(store: &ResourceStore, id: &ResourceId) {
    let source = tempdir().assured("the fixture has a source directory");
    std::fs::write(source.path().join("readme.txt"), b"content")
        .assured("the fixture writes its source file");
    store
        .install_from_directory(
            id.clone(),
            source.path(),
            ClusterNodeName::parse("node-1").assured("the node literal is a valid name"),
            Timestamp::from_unix_nanos(42),
        )
        .await
        .assured("a healthy store installs the version");
}

fn only(recorded: &Recorded) -> NodeFileFault {
    let faults = recorded.lock().clone();
    assert_eq!(faults.len(), 1, "exactly one storage fault: {faults:?}");
    faults[0]
}

#[nervix_primitives::test]
async fn a_failed_manifest_read_reaches_the_owner_and_keeps_an_ordinary_report() {
    let root = tempdir().assured("the fixture has a temporary resource root");
    let (store, recorded) = owned_store(root.path(), ResourceStoreLimits::default());
    let id = version(1);
    install(&store, &id).await;

    store
        .files
        .fail_next(NodeFile::ResourceManifest, NodeFileOperation::Read);
    let error = store
        .read_manifest(&id)
        .await
        .expect_err("the failing disk refuses the manifest read");
    assert!(
        format!("{error:#}").contains("Input/output error"),
        "the caller's report keeps the operating system's error: {error:#}"
    );
    let fault = only(&recorded);
    assert_eq!(fault.file, NodeFile::ResourceManifest);
    assert_eq!(fault.operation, NodeFileOperation::Read);
    assert_eq!(fault.code(), libc::EIO);

    let manifest = store
        .read_manifest(&id)
        .await
        .assured("a healthy read after the fault succeeds");
    assert!(manifest.is_some(), "the installed manifest reads again");
}

#[nervix_primitives::test]
async fn absent_obstructed_and_malformed_manifests_reach_no_owner() {
    let root = tempdir().assured("the fixture has a temporary resource root");
    let (store, recorded) = owned_store(root.path(), ResourceStoreLimits::default());
    let id = version(1);
    assert_eq!(
        store
            .read_manifest(&id)
            .await
            .assured("an absent copy is an ordinary outcome"),
        None
    );

    let version_root = store.version_root(&id);
    std::fs::create_dir_all(
        version_root
            .parent()
            .assured("a version has a resource parent directory"),
    )
    .assured("the fixture creates its resource directory");
    std::fs::write(&version_root, b"not a directory")
        .assured("the fixture obstructs the version directory");
    let obstructed = store
        .read_manifest(&id)
        .await
        .expect_err("the version path is a file");
    assert!(matches!(
        obstructed.current_context(),
        ResourceStoreError::ReadFile
    ));
    std::fs::remove_file(&version_root).assured("the fixture clears its obstruction");

    std::fs::create_dir_all(&version_root).assured("the fixture creates its version directory");
    std::fs::write(store.manifest_path(&id), b"{").assured("the fixture writes a bad manifest");
    let malformed = store
        .read_manifest(&id)
        .await
        .expect_err("the manifest is truncated");
    assert!(matches!(
        malformed.current_context(),
        ResourceStoreError::SerializeManifest
    ));
    assert!(
        recorded.lock().is_empty(),
        "refusals on healthy storage are not storage faults: {:?}",
        recorded.lock()
    );
}

#[nervix_primitives::test]
async fn a_failed_sync_of_a_staged_archive_reaches_the_owner() {
    let root = tempdir().assured("the fixture has a temporary resource root");
    let (store, recorded) = owned_store(root.path(), ResourceStoreLimits::default());
    let mut stager = store
        .create_archive_stager()
        .await
        .assured("a healthy store stages an archive");
    let chunk = store
        .admit_staging_bytes(b"archive bytes")
        .await
        .assured("the fixture's chunk is admitted");
    stager
        .write_chunk(chunk)
        .await
        .assured("a healthy disk takes the write");
    store
        .files
        .fail_next(NodeFile::ResourceArchive, NodeFileOperation::Sync);
    let Err(error) = stager.finish().await else {
        panic!("the failing disk refuses the sync");
    };
    assert!(matches!(
        error.current_context(),
        ResourceStoreError::WriteArchive
    ));
    let fault = only(&recorded);
    assert_eq!(fault.file, NodeFile::ResourceArchive);
    assert_eq!(fault.operation, NodeFileOperation::Sync);
}

#[nervix_primitives::test]
async fn an_archive_quota_reached_while_a_bundle_is_archived_reaches_no_owner() {
    let root = tempdir().assured("the fixture has a temporary resource root");
    let limits = ResourceStoreLimits {
        max_archive_bytes: 1024,
        max_extracted_bytes: 1024 * 1024,
        max_file_count: 8,
    };
    let (store, recorded) = owned_store(root.path(), limits);
    let mut stager = store
        .create_bundle_stager()
        .await
        .assured("a healthy store stages a bundle");
    stager
        .create_file(std::path::Path::new("large.bin"))
        .await
        .assured("the bundle takes its file");
    let chunk = store
        .admit_staging_bytes(&[7_u8; 4096])
        .await
        .assured("the fixture's chunk is admitted");
    stager
        .write_chunk(chunk)
        .await
        .assured("the extracted quota holds the file");
    let Err(error) = stager.finish().await else {
        panic!("the archive exceeds its quota");
    };
    assert!(
        matches!(
            error.current_context(),
            ResourceStoreError::ArchiveQuotaExceeded { .. }
        ),
        "{error:#}"
    );
    assert!(
        recorded.lock().is_empty(),
        "a configured quota is not a storage fault: {:?}",
        recorded.lock()
    );
}

#[nervix_primitives::test]
async fn a_failed_write_while_a_copy_installs_reaches_the_owner_and_leaves_no_version() {
    let root = tempdir().assured("the fixture has a temporary resource root");
    let source_root = tempdir().assured("the fixture has a source root");
    let (source, _) = owned_store(source_root.path(), ResourceStoreLimits::default());
    let id = version(1);
    install(&source, &id).await;
    let (store, recorded) = owned_store(root.path(), ResourceStoreLimits::default());
    let manifest = source
        .read_manifest(&id)
        .await
        .assured("the source manifest reads")
        .assured("the source holds the version");

    store
        .files
        .fail_next(NodeFile::ResourceContent, NodeFileOperation::Write);
    let refused = store
        .install_replica_from_archive_path(manifest.resource.clone(), source.archive_path(&id))
        .await
        .expect_err("the failing disk refuses the extracted write");
    assert!(matches!(
        refused.current_context(),
        ResourceStoreError::CreateResourceDir
    ));
    let fault = only(&recorded);
    assert_eq!(fault.file, NodeFile::ResourceContent);
    assert_eq!(fault.operation, NodeFileOperation::Write);
    assert_eq!(
        store
            .read_manifest(&id)
            .await
            .assured("an absent copy is an ordinary outcome"),
        None,
        "a failed installation leaves no visible version"
    );
}
