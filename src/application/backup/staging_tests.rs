//! Writing an archive's pieces into the node's staging area.
//!
//! Layer: test harness.
//! - **Owns.** Copying a staged section into an archive while bulk memory is full but for one
//!   chunk.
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
use crate::application::test_fixtures::{TestService, build_test_service_with_executor};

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
            .charge_owned(nervix_execution::DataKind::Source, bytes.to_vec())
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
    let available = executor
        .data_memory()
        .available_bytes(nervix_execution::DataKind::Source);
    let held = executor
        .try_reserve(
            nervix_execution::DataKind::Source,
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
    assert_eq!(executor.reserved(nervix_execution::DataKind::Source), 0);
    drop(service);
    std::fs::remove_dir_all(&path).discarded("the throwaway test database may already be gone");
}
