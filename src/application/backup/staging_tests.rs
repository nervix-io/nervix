//! Assembling an archive in the node's staging area.
//!
//! Layer: test harness.
//! - **Owns.** Putting an archive together with Data full except for one chunk, and while the
//!   staging area holds it only once; and a whole backup whose node has no staging room at first.
//! - **Depends on.** The archive's staging emitter, the node's staging area, the executor's memory
//!   classes and the service fixtures.
//! - **Must not know.** Cuts, the interconnect or how a client downloads an archive.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::io::Write as _;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{CommandExecutionEffect, Consensus};
use nervix_models::{Statement, UserName};
use nervix_primitives::{sync::Arc, time::timeout};
use nervix_recovery::Discarded as _;

use super::*;
use crate::{
    application::test_fixtures::{
        TestService, build_test_service_inner, build_test_service_with_executor,
        expiring_execution_reference, test_execution_reference,
    },
    runtime::Runtime,
};

/// How long a test waits for work that nothing it left held can keep from finishing.
const PROGRESS: Duration = Duration::from_secs(20);

/// How long a test watches work that must stay held back.
const HELD_BACK: Duration = Duration::from_millis(300);

/// A captured section of `bytes`, in a staged file of its own.
async fn captured(runtime: &Runtime, path: SectionPath, bytes: &[u8]) -> MeasuredSection {
    let chunk: usize = runtime
        .executor()
        .limits()
        .bulk_chunk_bytes
        .as_u64()
        .arch_into();
    let mut volume = runtime.snapshot_staging().volume();
    for chunk in bytes.chunks(chunk) {
        let charged = runtime
            .executor()
            .charge_owned(nervix_execution::DataKind::Source, chunk.to_vec())
            .await
            .assured("an idle node admits one chunk");
        volume
            .extend(charged)
            .await
            .assured("the staging area has room for the section");
    }
    let part = volume.close_part();
    let volume = volume
        .finish()
        .await
        .assured("the section is complete")
        .assured("a section with bytes has a file");
    MeasuredSection {
        entry: SectionEntry {
            path,
            content: SectionContent::ResourceArchive,
            length: part.length,
            digest: SectionDigester::digest_of(bytes),
        },
        domain: None,
        source: SectionSource::Captured(PlacedSection {
            volume: Arc::new(volume),
            part,
        }),
    }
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

/// The archive `layout` describes, as the format's own writer puts it together from `contents`.
fn written_by_the_format(
    layout: &ArchiveLayout,
    contents: &BTreeMap<SectionPath, Vec<u8>>,
) -> Vec<u8> {
    let mut archive = Vec::new();
    layout
        .write_to(&mut archive, |entry, writer| {
            writer.write_all(
                contents
                    .get(&entry.path)
                    .assured("the test holds the bytes of every section"),
            )
        })
        .assured("the test sections form an archive");
    archive
}

/// The bytes a download of `archive` reads.
async fn read_archive(archive: &StagedAssembly) -> Vec<u8> {
    let mut reader = archive.reader();
    let mut bytes = Vec::new();
    while let Some(chunk) = reader
        .next_chunk(64 * 1024)
        .await
        .assured("the archive reads")
    {
        bytes.extend_from_slice(chunk.as_ref());
    }
    bytes
}

/// The bytes between an archive's sections wait for memory while the archive holds no chunk of a
/// section. With room for one chunk and nothing more, they would otherwise wait for room beside the
/// chunk that is held.
#[nervix_primitives::test]
async fn an_archive_is_assembled_with_room_for_one_chunk() {
    let executor = Executor::default();
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service_with_executor(false, executor.clone()).await;
    let runtime = &service.inner.runtime;
    let chunk = executor.limits().bulk_chunk_bytes.as_u64();
    let chunk_length: usize = chunk.arch_into();

    let domain = DomainName::parse("prod").assured("the test domain is a valid literal name");
    let resource = ResourceName::parse("weights").assured("the test resource name is valid");
    let source = tempfile::tempdir().assured("the temporary directory is writable");
    std::fs::write(
        source.path().join("weights.bin"),
        vec![5_u8; 3 * chunk_length],
    )
    .assured("the temporary directory is writable");
    let id = ResourceId::new(domain.clone(), resource.clone(), 1);
    service
        .inner
        .resource_store
        .install_from_directory(
            id.clone(),
            source.path(),
            service.inner.consensus.local_node_id().clone(),
            Timestamp::from_unix_nanos(1),
        )
        .await
        .assured("the resource installs");
    let installed = std::fs::read(service.inner.resource_store.archive_path(&id))
        .assured("the installed archive reads");
    let users = vec![3_u8; 2 * chunk_length + 1];
    let sections = vec![
        captured(runtime, SectionPath::users(), &users).await,
        MeasuredSection {
            entry: SectionEntry {
                path: SectionPath::resource_archive(&domain, &resource, NonZeroU64::MIN),
                content: SectionContent::ResourceArchive,
                length: installed.len().arch_into(),
                digest: SectionDigester::digest_of(&installed),
            },
            domain: Some(domain),
            source: SectionSource::ResourceArchive(id),
        },
    ];
    let layout = archive_of(&sections);
    let mut contents = BTreeMap::new();
    contents.insert(sections[0].entry.path.clone(), users);
    contents.insert(sections[1].entry.path.clone(), installed);

    let available = executor
        .data_memory()
        .available_bytes(nervix_execution::DataKind::Source);
    let held = executor
        .try_reserve(
            nervix_execution::DataKind::Source,
            available
                .checked_sub(chunk)
                .assured("the default Data limit holds more than one chunk"),
        )
        .assured("the test leaves room for one chunk");
    let archive = timeout(
        PROGRESS,
        service.stage_archive(&layout, &sections, runtime.snapshot_staging().volume()),
    )
    .await
    .expect("nothing waits for memory while the archive holds a chunk")
    .assured("the archive fits the staging area");
    drop(held);

    assert_eq!(
        read_archive(&archive).await,
        written_by_the_format(&layout, &contents)
    );
    drop((archive, sections));
    assert_eq!(executor.reserved(nervix_execution::DataKind::Source), 0);
    drop(service);
    std::fs::remove_dir_all(&path).discarded("the throwaway test database may already be gone");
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
    let domain = DomainName::parse("prod").assured("the test domain is a valid literal name");
    let mut sections = Vec::new();
    let mut contents = BTreeMap::new();
    for (index, section_path) in [SectionPath::users(), SectionPath::domain_models(&domain)]
        .into_iter()
        .enumerate()
    {
        let fill = u8::try_from(index).assured("the test has two sections");
        let bytes = vec![fill; 700 * 1024];
        sections.push(captured(&runtime, section_path.clone(), &bytes).await);
        contents.insert(section_path, bytes);
    }
    let layout = archive_of(&sections);

    let archive = timeout(
        PROGRESS,
        service.stage_archive(&layout, &sections, runtime.snapshot_staging().volume()),
    )
    .await
    .expect("the archive never waits for the room its own sections hold")
    .assured("the archive fits the staging area");
    let bytes = read_archive(&archive).await;
    assert_eq!(archive.length(), layout.total_bytes());
    assert_eq!(bytes, written_by_the_format(&layout, &contents));
    assert_eq!(
        &archive.digest(),
        SectionDigester::digest_of(&bytes).as_bytes()
    );
    drop((archive, sections));
    drop(service);
    std::fs::remove_dir_all(&path).discarded("the throwaway test database may already be gone");
}

/// A node that leads its cluster and has one stopped domain. Its staging area holds three MiB.
struct BackingNode {
    service: SessionServiceImpl,
    fixture: TestService,
    consensus: Consensus,
    runtime: Runtime,
}

impl BackingNode {
    async fn new() -> Self {
        let runtime = Runtime::with_staging_area(3, None);
        let (fixture, consensus) = build_test_service_inner(true, None, runtime.clone()).await;
        let service = fixture.service.clone();
        service
            .inner
            .consensus
            .install_cluster_identity(current_timestamp())
            .await
            .assured("the leading fixture installs its identity");
        Self {
            service,
            fixture,
            consensus,
            runtime,
        }
    }

    fn user() -> UserName {
        UserName::parse("alice").assured("the test user is a valid literal name")
    }

    /// The backup of the node's domain, without resource bytes.
    fn backup(capture: BackupCapture) -> Backup {
        Backup {
            scope: BackupScope::Domain(Some(
                DomainName::parse("default").assured("the fixture domain name is valid"),
            )),
            destination: "held.nvxb".to_string(),
            resources: BackupResources::Omitted,
            capture,
        }
    }

    fn admitted(reference: CommandExecutionReference, backup: &Backup) -> CommandExecution {
        CommandExecution::applying(
            reference,
            Self::user(),
            None,
            [7; 32],
            current_timestamp(),
            CommandExecutionEffect::Statement {
                source: "BACKUP DOMAIN default TO 'held.nvxb'".to_string(),
                statement: Box::new(Statement::Backup(backup.clone())),
            },
        )
    }

    fn discard(self) {
        let path = self.fixture.path.clone();
        drop(self);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    /// A backup that finds the staging area full waits, holding nothing of it, and completes once
    /// room frees. Its archive then holds what the backup reported.
    async fn completes_once_room_frees(self, capture: BackupCapture) {
        let staging = self.runtime.snapshot_staging();
        let held = staging.filled();
        let backup = Self::backup(capture);
        let reference = test_execution_reference();
        let execution = Self::admitted(reference.clone(), &backup);
        let result = {
            let mut running = std::pin::pin!(self.service.execute_backup(&execution, backup));
            assert!(
                timeout(HELD_BACK, running.as_mut()).await.is_err(),
                "a backup without staging room is held back"
            );
            assert!(
                !self.service.inner.retained_backups.retains(&reference),
                "a backup that waits has no archive"
            );
            drop(held);
            timeout(PROGRESS, running)
                .await
                .expect("the backup goes on once the area has room")
        };

        assert_eq!(
            result.disposition,
            CommandDisposition::Completed {
                already_existed: false
            },
            "{}",
            result.message
        );
        let summary = result
            .backup
            .assured("a completed backup reports its archive");
        let lease = self
            .service
            .inner
            .retained_backups
            .open(&reference, &Self::user(), current_timestamp())
            .assured("the archive is retained for its download");
        let bytes = read_archive(lease.archive()).await;
        let length: u64 = bytes.len().arch_into();
        assert_eq!(summary.total_bytes.get(), length);
        assert_eq!(
            summary.digest,
            ArchiveDigest::from_bytes(*SectionDigester::digest_of(&bytes).as_bytes())
        );
        assert!(
            staging.can_promise(1) && !staging.can_promise(3),
            "the backup keeps the room of its archive alone"
        );
        drop(lease);
        self.discard();
    }
}

#[nervix_primitives::test]
async fn a_backup_of_configuration_waits_for_staging_room_and_then_completes() {
    BackingNode::new()
        .await
        .completes_once_room_frees(BackupCapture::ConfigurationOnly)
        .await;
}

#[nervix_primitives::test]
async fn a_live_backup_waits_for_staging_room_and_then_completes() {
    BackingNode::new()
        .await
        .completes_once_room_frees(BackupCapture::Live)
        .await;
}

/// Nobody can download the archive of a backup whose retry validity ended, so it stops waiting for
/// room then, and says what it waited for.
#[nervix_primitives::test]
async fn a_backup_stops_waiting_for_staging_room_when_its_retry_validity_ends() {
    let node = BackingNode::new().await;
    let held = node.runtime.snapshot_staging().filled();
    let validity = node.service.command_execution_policy().retry_validity();
    let reference = expiring_execution_reference(validity, HELD_BACK);
    let backup = BackingNode::backup(BackupCapture::ConfigurationOnly);
    let execution = BackingNode::admitted(reference.clone(), &backup);

    let result = timeout(PROGRESS, node.service.execute_backup(&execution, backup))
        .await
        .expect("the wait ends with the backup's retry validity");

    assert_eq!(result.disposition, CommandDisposition::Failed);
    assert!(
        result.message.contains(&format!(
            "the backup's retry validity ended while it waited for staging room on node '{}'",
            node.service.inner.consensus.local_node_id()
        )),
        "{}",
        result.message
    );
    assert!(!node.service.inner.retained_backups.retains(&reference));
    drop(held);
    assert!(
        node.runtime.snapshot_staging().can_promise(3),
        "a backup that ended has no claim to the room any more"
    );
    node.discard();
}

/// The node that leads the cluster next runs an applying backup, so one that waits on a node that
/// stops leading ends there without an outcome, for a repetition to learn.
#[nervix_primitives::test]
async fn a_backup_stops_waiting_for_staging_room_when_its_node_stops_leading() {
    let node = BackingNode::new().await;
    let held = node.runtime.snapshot_staging().filled();
    let backup = BackingNode::backup(BackupCapture::ConfigurationOnly);
    let reference = test_execution_reference();
    let execution = BackingNode::admitted(reference.clone(), &backup);

    let result = {
        let mut running = std::pin::pin!(node.service.execute_backup(&execution, backup));
        assert!(
            timeout(HELD_BACK, running.as_mut()).await.is_err(),
            "a backup without staging room is held back"
        );
        node.consensus.shutdown().await;
        timeout(PROGRESS, running)
            .await
            .expect("the wait ends with the tenure of the node that leads the backup")
    };

    assert_eq!(
        result.disposition,
        CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::LeadershipLost),
        "{}",
        result.message
    );
    assert!(
        result
            .message
            .contains("backup coordinator lost its leader tenure while it waited for staging room"),
        "{}",
        result.message
    );
    assert!(!node.service.inner.retained_backups.retains(&reference));
    drop(held);
    assert!(
        node.runtime.snapshot_staging().can_promise(3),
        "a backup that ended has no claim to the room any more"
    );
    node.discard();
}
