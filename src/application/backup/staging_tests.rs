//! Writing an archive's pieces into the node's staging area.
//!
//! Layer: test harness.
//! - **Owns.** Copying a staged section into an archive while bulk memory is full but for one
//!   chunk, and assembling an archive the staging area holds only once.
//! - **Depends on.** The archive's staging emitter and the executor's memory classes.
//! - **Must not know.** Cuts, the interconnect or how a client downloads an archive.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::time::timeout;
use nervix_recovery::Discarded as _;

use super::*;
use crate::{
    application::test_fixtures::{
        TestService, build_test_service_inner, build_test_service_with_executor,
    },
    runtime::Runtime,
};

/// How long a test waits for work that nothing it left held can keep from finishing.
const PROGRESS: Duration = Duration::from_secs(20);

/// A section copied behind buffered archive bytes asks for the buffered bytes' room while it holds
/// no chunk of the section: with room for one chunk and nothing more, it would otherwise wait for
/// room beside the chunk it holds.
#[nervix_primitives::test]
async fn a_section_is_copied_behind_buffered_bytes_with_room_for_one_chunk() {
    let executor = Executor::default();
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service_with_executor(false, executor.clone()).await;
    let chunk = executor.limits().bulk_chunk_bytes.as_u64();
    let chunk_length = usize::try_from(chunk).assured("a bulk chunk fits the address space");
    let copied = vec![3_u8; 2 * chunk_length];
    let mut section = service
        .inner
        .runtime
        .stage_artifact(copied.len().arch_into())
        .await
        .assured("the staging quota holds the section");
    for bytes in copied.chunks(chunk_length) {
        let charged = executor
            .charge_owned(MemoryClass::Bulk, bytes.to_vec())
            .await
            .assured("an untouched class charges one chunk");
        section
            .write_chunk(charged)
            .await
            .assured("one chunk of the section is staged");
    }
    let section = section
        .finish_artifact()
        .await
        .assured("the section is complete");
    let entry = SectionEntry {
        path: SectionPath::users(),
        content: SectionContent::ResourceArchive,
        length: section.length(),
        digest: SectionDigester::digest_of(&copied),
    };
    let header = vec![1_u8; 512];
    let total = u64::try_from(header.len())
        .assured("a short header's length fits 64 bits")
        .checked_add(section.length())
        .assured("the test archive is small");
    let writer = service
        .inner
        .runtime
        .stage_artifact(total)
        .await
        .assured("the staging quota holds the archive");
    let mut emitter = StagingEmitter::new(writer, executor.clone());
    emitter
        .write(&header)
        .await
        .assured("a header shorter than a chunk is buffered");
    let available = executor.memory(MemoryClass::Bulk).available_bytes();
    let held = executor
        .try_reserve(
            MemoryClass::Bulk,
            available
                .checked_sub(chunk)
                .assured("the default bulk class holds more than one chunk"),
        )
        .assured("the test leaves room for one chunk");

    timeout(
        PROGRESS,
        service.copy_captured_section(&section, &entry, &mut emitter),
    )
    .await
    .expect("the buffered bytes are written before a chunk of the section is held")
    .assured("the section is copied");

    let archive = emitter
        .finish()
        .await
        .assured("the archive holds its declared bytes");
    let mut expected = header;
    expected.extend_from_slice(&copied);
    assert_eq!(
        std::fs::read(archive.path()).assured("the staged archive reads"),
        expected
    );
    drop((held, archive, section));
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    drop(service);
    std::fs::remove_dir_all(&path).discarded("the throwaway test database may already be gone");
}

/// The layout of a cluster archive that holds `sections`.
fn archive_of(sections: &[MeasuredSection]) -> ArchiveLayout {
    ArchiveLayout::new(BackupManifest {
        producer_version: env!("CARGO_PKG_VERSION").to_string(),
        language_version: PLEXUS_LANGUAGE_VERSION.to_string(),
        cluster_id: "test".to_string(),
        cluster_uid: uuid::Builder::from_random_bytes([0x17; 16]).into_uuid(),
        captured_at: Timestamp::from_unix_nanos(1),
        scope: ArchiveScope::Cluster,
        resources: BackupResources::Omitted,
        domains: Vec::new(),
        sections: sections
            .iter()
            .map(|section| section.entry.clone())
            .collect(),
    })
    .assured("the test sections form an archive")
}

/// The sections a backup captured hold staging room while its archive is assembled. An archive
/// that fits the staging area, but not twice, is assembled from them all the same.
#[nervix_primitives::test]
async fn an_archive_larger_than_half_the_staging_area_is_assembled() {
    // Two captured sections take two of the area's three mebibytes, and the archive needs two.
    let runtime = Runtime::with_staging_area(3, None);
    let (test_service, _consensus) = build_test_service_inner(false, None, runtime.clone()).await;
    let TestService {
        service,
        registry: _registry,
        path,
    } = test_service;
    let mut sections = Vec::new();
    let mut expected = Vec::new();
    let domain = DomainName::parse("prod").assured("the test domain is a valid literal name");
    for (index, section_path) in [SectionPath::users(), SectionPath::domain_models(&domain)]
        .into_iter()
        .enumerate()
    {
        let fill = u8::try_from(index).assured("the test has two sections");
        let captured = vec![fill; 700 * 1024];
        let mut writer = runtime
            .stage_artifact(captured.len().arch_into())
            .await
            .assured("the staging area has room for both sections");
        let charged = runtime
            .executor()
            .charge_owned(MemoryClass::Bulk, captured.clone())
            .await
            .assured("an untouched class charges one section");
        writer
            .write_chunk(charged)
            .await
            .assured("the section is staged");
        let artifact = writer
            .finish_artifact()
            .await
            .assured("the section is complete");
        sections.push(MeasuredSection {
            entry: SectionEntry {
                path: section_path,
                content: SectionContent::ResourceArchive,
                length: artifact.length(),
                digest: SectionDigester::digest_of(&captured),
            },
            domain: None,
            source: SectionSource::Captured(Arc::new(artifact)),
        });
        expected.push(captured);
    }
    let layout = archive_of(&sections);

    let archive = timeout(PROGRESS, service.stage_archive(&layout, &sections))
        .await
        .expect("the archive never waits for the room its own sections hold")
        .assured("the archive fits the staging area");
    let bytes = std::fs::read(archive.path()).assured("the staged archive reads");
    assert_eq!(archive.length(), layout.total_bytes());
    for captured in expected {
        assert!(
            bytes
                .windows(captured.len())
                .any(|window| window == captured.as_slice()),
            "the archive holds every byte each section captured"
        );
    }
    drop((archive, sections));
    drop(service);
    std::fs::remove_dir_all(&path).discarded("the throwaway test database may already be gone");
}
