//! The memory a restore holds, and the room its conversions take.
//!
//! Layer: test harness.
//! - **Owns.** A restore's archive whose deduplicator keyspace converts while the memory classes it
//!   uses are full, beside an operation that waits for a whole class and beside another restore, and
//!   an archive one class could never hold.
//! - **Depends on.** The restore's own preparation and conversion entry points and the executor's
//!   memory classes.
//! - **Must not know.** Sessions, consensus steps or how a checkpoint is installed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_backup::{
    ArchiveLayout, ArchiveRecord as _, ArchiveScope, BackupManifest, DeduplicatorStateDescriptor,
    DescribedRuntimeState, DomainCapture, DomainRecord, RaftLogPosition, SectionContent,
    SectionDigester, SectionEntry, SectionPath,
};
use nervix_execution::{ChargedBytes, ExecutionConfig, Executor, Reservation};
use nervix_models::{
    BackupCut, BackupResources, BranchKeyFields, DomainName, DomainPace, DomainStartPoint,
    DomainStatus, EntityLabelLimits, EntityLabelPolicy, EntityLabels, ModelKind, ModelName,
    NodeRef, ResourceUploads, Restore, RestoreLifecycle, RestoreMode, RestoreScope, RestoreState,
    SchemaFingerprint, Timestamp, Unit, UserName,
};
use nervix_primitives::{
    sync::{Arc, StdArc},
    time::timeout,
};
use nervix_recovery::Discarded as _;
use ubyte::ByteUnit;

use super::{
    branch_state::{
        BranchStateRestoreError, RestoreAdmissionPolicy, prepare_deduplicator_checkpoint,
    },
    prepare::{PlannedRestore, RestoreRefusal, VerifiedArchive, create_statements},
    steps::read_sent_chunk,
};
use crate::{
    application::{
        session_service::SessionServiceImpl,
        test_fixtures::{TestService, build_test_service_with_executor},
        transaction::restored::RestoredDomainInputs,
    },
    registry::{PlannedTransactionStepKind, RestorePlan},
    runtime::{Runtime, StagedArtifact},
    runtime_schema::RuntimeRecordBatch,
};

/// How long a test waits for work that nothing it left held can keep from finishing.
const PROGRESS: Duration = Duration::from_secs(20);

/// The Plexus of the archived domain, whose one deduplicator keys on a text and a number.
const MODELS: &str = "CREATE SCHEMA payment ( transaction_id STRING, amount I64 );\nCREATE RELAY \
                      payments SCHEMA payment UNPARAMETRIZED;\nCREATE RELAY unique_payments \
                      SCHEMA payment UNPARAMETRIZED;\nCREATE DEDUPLICATOR unique_payment_filter \
                      FROM payments DEDUPLICATE ON SCHEMA payment INHERIT ALL MAX TIME 30m \
                      UNPARAMETRIZED TO unique_payments INHERIT ALL FLUSH IMMEDIATE;\n";

fn domain() -> DomainName {
    DomainName::parse("prod").assured("the test domain is a valid literal name")
}

fn deduplicator() -> ModelName {
    ModelName::parse("unique_payment_filter").assured("the test entity is a valid literal name")
}

/// The archived key columns of the deduplicator and the time each key was seen.
fn key_schema() -> StdArc<ArrowSchema> {
    StdArc::new(ArrowSchema::new(vec![
        Field::new("transaction_id", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new(
            nervix_backup::DEDUPLICATOR_SEEN_AT_COLUMN,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
            false,
        ),
    ]))
}

/// What one archive holds of its deduplicator's keyspace.
#[derive(Debug, Clone, Copy)]
struct Keyspace {
    groups: u32,
    keys_per_group: u32,
    text_bytes: usize,
}

impl Keyspace {
    fn keys(self) -> u64 {
        u64::from(self.groups)
            .checked_mul(u64::from(self.keys_per_group))
            .assured("the test keyspace is small")
    }

    /// The keys of `group` as the Arrow section an archive holds them in.
    async fn section(self, group: u32) -> Vec<u8> {
        let mut texts = Vec::new();
        let mut amounts = Vec::new();
        let mut seen = Vec::new();
        for row in 0..self.keys_per_group {
            let name = format!("{group}-{row}");
            let padding = self
                .text_bytes
                .checked_sub(name.len())
                .assured("a test key is longer than its name");
            texts.push(format!("{}{name}", "k".repeat(padding)));
            amounts.push(i64::from(row));
            seen.push(1_790_000_000_000_000_000_i64 + i64::from(row));
        }
        let schema = key_schema();
        let columns: Vec<ArrayRef> = vec![
            StdArc::new(StringArray::from(texts)),
            StdArc::new(Int64Array::from(amounts)),
            StdArc::new(TimestampNanosecondArray::from(seen).with_timezone("+00:00")),
        ];
        let batch = RecordBatch::try_new(StdArc::clone(&schema), columns)
            .assured("the test key columns have the key schema");
        let encoded = RuntimeRecordBatch::encode_arrow_snapshot_projection(
            &Executor::default(),
            crate::runtime_schema::SectionEncoding {
                projection: 4 * 1024 * 1024,
                writer: 0,
                encoded: 4 * 1024 * 1024,
            },
            move || {
                RuntimeRecordBatch::from_record_batch(StdArc::clone(&schema), batch.clone())
                    .map_err(|error| {
                        error.change_context(super::branch_state::BranchStateRestoreError::Keys)
                    })
            },
        )
        .await
        .assured("a small key group encodes");
        encoded.as_ref().to_vec()
    }
}

struct TestSection {
    entry: SectionEntry,
    bytes: Vec<u8>,
}

fn section(path: SectionPath, content: SectionContent, bytes: Vec<u8>) -> TestSection {
    TestSection {
        entry: SectionEntry {
            path,
            content,
            length: u64::try_from(bytes.len()).assured("a test section's length fits 64 bits"),
            digest: SectionDigester::digest_of(&bytes),
        },
        bytes,
    }
}

/// An archive of one stopped domain whose deduplicator, of the shape `schema` names, holds
/// `keyspace`.
async fn archive(keyspace: Keyspace, schema: SchemaFingerprint) -> Vec<u8> {
    let domain = domain();
    let entity = deduplicator();
    let record = DomainRecord {
        domain: domain.clone(),
        labels: EntityLabels::default(),
        pace: DomainPace::Unpaced,
        status: DomainStatus::Stopped,
        start_version: 0,
        start_point: DomainStartPoint::Resume,
        clock: None,
        logical_frontier: None,
        resources: Vec::new(),
    };
    let descriptor = DeduplicatorStateDescriptor {
        domain: domain.clone(),
        entity: entity.clone(),
        unit: Unit::SINGLE,
        schema,
        branch_fingerprint: None,
        branch: BranchKeyFields::Unparametrized,
        revision: 5,
        incarnation: None,
        keys: keyspace.keys(),
        groups: keyspace.groups,
    };
    let mut sections = vec![
        section(
            SectionPath::domain_record(&domain),
            SectionContent::Record(DomainRecord::KIND),
            record.encode().assured("the domain record encodes"),
        ),
        section(
            SectionPath::domain_models(&domain),
            SectionContent::Plexus,
            MODELS.as_bytes().to_vec(),
        ),
        section(
            SectionPath::deduplicator_descriptor(&domain, &entity, Unit::SINGLE, None),
            SectionContent::Record(DeduplicatorStateDescriptor::KIND),
            descriptor
                .encode()
                .assured("the keyspace descriptor encodes"),
        ),
    ];
    for group in 0..keyspace.groups {
        sections.push(section(
            SectionPath::deduplicator_keys(&domain, &entity, Unit::SINGLE, None, group),
            SectionContent::DeduplicatorKeys,
            keyspace.section(group).await,
        ));
    }
    let manifest = BackupManifest {
        producer_version: "0.1.0-dev".to_string(),
        language_version: "0.1.0-dev".to_string(),
        cluster_id: "test".to_string(),
        cluster_uid: uuid::Builder::from_random_bytes([0x17; 16]).into_uuid(),
        captured_at: Timestamp::from_unix_nanos(1_790_000_000_123_456_789),
        scope: ArchiveScope::Domain(domain.clone()),
        resources: BackupResources::Included,
        domains: vec![DomainCapture {
            entity_label_policy: EntityLabelPolicy {
                revision: std::num::NonZeroU64::MIN,
                limits: EntityLabelLimits::from(&nervix_models::ClusterParameterValues::default()),
            },
            domain,
            revision: 7,
            raft_log: RaftLogPosition { term: 1, index: 7 },
            cut: BackupCut::Stopped,
        }],
        sections: sections
            .iter()
            .map(|section| section.entry.clone())
            .collect(),
    };
    let layout = ArchiveLayout::new(manifest).assured("the test archive lays out");
    let mut bytes = Vec::new();
    let mut remaining = sections.iter();
    layout
        .write_to(&mut bytes, |entry, writer| {
            let section = remaining
                .next()
                .assured("the layout asks for the sections in manifest order");
            assert_eq!(&section.entry, entry);
            std::io::Write::write_all(writer, &section.bytes)
        })
        .assured("the test archive writes");
    bytes
}

/// The restore of the archived domain, with its state and left stopped.
fn restore() -> Restore {
    Restore {
        scope: RestoreScope::Domain {
            domain: domain(),
            target: None,
        },
        source: "held.nvxb".to_owned(),
        mode: RestoreMode::Apply,
        state: RestoreState::All,
        lifecycle: RestoreLifecycle::Stopped,
    }
}

fn user() -> UserName {
    UserName::parse("alice").assured("the test user is a valid literal name")
}

/// A node with a reduced Data limit so the restore can fill it using a small fixture.
struct Node {
    executor: Executor,
    service: SessionServiceImpl,
    fixture: TestService,
}

impl Node {
    async fn new(data_limit: ByteUnit) -> Self {
        let executor = Executor::new(ExecutionConfig {
            data: nervix_execution::DataLimits {
                data: data_limit,
                ..nervix_execution::ExecutionConfig::default().data
            },
            limits: nervix_execution::OperationLimits {
                relay_encoded_bytes: ByteUnit::Kibibyte(1),
                relay_decoded_bytes: ByteUnit::Kibibyte(1),
                relay_scratch_bytes: ByteUnit::Kibibyte(1),
                ..Default::default()
            },
            ..ExecutionConfig::default()
        })
        .assured("the test budgets validate");
        let fixture = build_test_service_with_executor(false, executor.clone()).await;
        Self {
            executor,
            service: fixture.service.clone(),
            fixture,
        }
    }

    fn runtime(&self) -> &Runtime {
        &self.service.inner.runtime
    }

    async fn staged(&self, bytes: Vec<u8>) -> Arc<StagedArtifact> {
        let length = u64::try_from(bytes.len()).assured("a test archive's length fits 64 bits");
        let mut writer = self
            .runtime()
            .stage_artifact(length)
            .await
            .assured("the staging quota holds the test archive");
        for chunk in bytes.chunks(64 * 1024) {
            let charge = self
                .executor
                .charge_owned(nervix_execution::DataKind::Source, chunk.to_vec())
                .await
                .assured("a chunk is admitted");
            writer
                .write_chunk(charge)
                .await
                .assured("a chunk is staged");
        }
        let artifact = writer
            .finish_artifact()
            .await
            .assured("the staged archive is complete");
        Arc::new(artifact)
    }

    /// The archive of `keyspace` as a restore of this node verified it: the archived deduplicator
    /// has the shape the restored models give it here.
    async fn verified(&self, keyspace: Keyspace) -> VerifiedArchive {
        let unmatched = SchemaFingerprint::from_digest([3; 32]);
        let small = Keyspace {
            groups: 1,
            keys_per_group: 1,
            text_bytes: 8,
        };
        let template = self.staged(archive(small, unmatched).await).await;
        let template = self
            .service
            .verify_restore_archive(template)
            .await
            .assured("the template archive verifies");
        let schema = self.restored_shape(&template).await;
        drop(template);
        let artifact = self.staged(archive(keyspace, schema).await).await;
        self.service
            .verify_restore_archive(artifact)
            .await
            .assured("the test archive verifies")
    }

    /// The shape the models of `archive` give its deduplicator on this node.
    async fn restored_shape(&self, archive: &VerifiedArchive) -> SchemaFingerprint {
        let plan = self.planned(archive).await;
        let domain = plan
            .domains
            .get(&domain())
            .assured("the restore recreates the archived domain");
        let run = self
            .service
            .plan_restored_model_run(
                RestoredDomainInputs {
                    state: &domain.state,
                    resources: &BTreeMap::new(),
                    completed: ResourceUploads::default(),
                    partitions: domain.partitions.as_ref(),
                },
                &create_statements(domain),
            )
            .await
            .assured("the archived models form a valid configuration");
        let reference = NodeRef::new(ModelKind::Deduplicator, deduplicator());
        for step in run.steps().iter().rev() {
            let PlannedTransactionStepKind::Models { plan } = &step.kind else {
                continue;
            };
            let Some(schedule) = &plan.schedule else {
                continue;
            };
            let placed = schedule
                .node(&reference)
                .assured("the archived models declare the deduplicator");
            return placed.node.schema_fingerprint;
        }
        panic!("the model run schedules its models");
    }

    /// The restore of `archive` planned against this node's empty cluster.
    async fn planned(&self, archive: &VerifiedArchive) -> RestorePlan {
        self.service
            .plan_restore(&restore(), archive, &BTreeSet::new())
            .await
            .assured("the restore of the archive plans")
    }

    /// Plans the whole restore of `archive`, its conversions included.
    async fn plan(
        &self,
        archive: VerifiedArchive,
    ) -> Result<PlannedRestore, Report<RestoreRefusal>> {
        self.service
            .plan_whole_restore(&user(), &restore(), archive)
            .await
    }

    fn hold_free_data(&self) -> Reservation {
        let kind = nervix_execution::DataKind::Source;
        self.executor
            .try_reserve(kind, self.executor.data_memory().available_bytes(kind))
            .assured("the free bytes of Data are granted at once")
    }

    fn policy(&self) -> RestoreAdmissionPolicy {
        RestoreAdmissionPolicy::new(&self.service.inner.operational.control_plane)
    }

    /// What is held of restore metadata now.
    fn held_data(&self) -> u64 {
        self.executor.reserved(nervix_execution::DataKind::Source)
    }

    fn close(self) {
        let Self {
            service, fixture, ..
        } = self;
        drop(service);
        std::fs::remove_dir_all(&fixture.path)
            .discarded("the throwaway test database may already be gone");
    }
}

/// The archived keyspace of the test deduplicator.
fn archived_keyspace(
    archive: &VerifiedArchive,
) -> (
    &DeduplicatorStateDescriptor,
    &[nervix_backup::DescribedSection],
) {
    for state in archive.states_for(&domain()) {
        if let DescribedRuntimeState::Deduplicator {
            descriptor, groups, ..
        } = state
        {
            return (descriptor, groups);
        }
    }
    panic!("the test archive holds a deduplicator keyspace");
}

/// Eight keys of half a mebibyte each, so a conversion takes a few mebibytes more than its archive's
/// description holds.
const LARGE_KEYS: Keyspace = Keyspace {
    groups: 4,
    keys_per_group: 2,
    text_bytes: 512 * 1024,
};

/// A keyspace converts within what its restore holds: a class full but for the restore's own
/// description and room never stops it.
#[nervix_primitives::test]
async fn a_keyspace_converts_within_the_data_its_restore_holds() {
    let node = Node::new(ByteUnit::Mebibyte(64)).await;
    let archive = node.verified(LARGE_KEYS).await;
    let held = node.hold_free_data();

    // Beside the description alone the conversion finds no room, and says so at once.
    let plan = node.planned(&archive).await;
    let (descriptor, groups) = archived_keyspace(&archive);
    let room = archive.conversion_room(archive.conversions().clone());
    let failure = timeout(
        PROGRESS,
        prepare_deduplicator_checkpoint(
            node.runtime(),
            &archive,
            &room,
            descriptor,
            groups,
            &key_schema(),
            node.policy(),
        ),
    )
    .await
    .expect("a conversion never waits for room beside its archive's description")
    .expect_err("a full class has no room for the keys");
    let missing = BranchStateRestoreError::missing_room(&failure)
        .expect("the conversion asks its restore for room");
    drop((room, plan, held));

    // The restore gives everything back, and waits for its description and the room as one charge.
    let reopened = node
        .service
        .reopen_with_conversion_room(archive, missing)
        .await
        .assured("an untouched class grants the description and the room");
    drop(reopened.conversions);
    let planned = timeout(PROGRESS, node.plan(reopened.archive))
        .await
        .assured("the restore does not wait behind its own description")
        .assured("the restore finds the combined room for its groups, keys and encoder");
    let held = node.hold_free_data();
    let (descriptor, groups) = archived_keyspace(&planned.archive);
    let room = planned
        .archive
        .conversion_room(planned.archive.conversions().clone());
    let checkpoint = timeout(
        PROGRESS,
        prepare_deduplicator_checkpoint(
            node.runtime(),
            &planned.archive,
            &room,
            descriptor,
            groups,
            &key_schema(),
            node.policy(),
        ),
    )
    .await
    .expect("the conversion draws its keys from what the restore holds")
    .assured("the archived keyspace converts");

    assert!(checkpoint.length() > 0);
    drop((held, checkpoint, room));
    drop(planned);
    assert_eq!(
        node.held_data(),
        0,
        "a restore that ended holds nothing of the class"
    );
    node.close();
}

/// An operation that waits for a whole class takes every byte the class frees until it is granted.
/// A restore planned meanwhile gives back its description before it waits for its keys' room, so the
/// operation is granted the class and the restore is planned after it, rather than each waiting for
/// what the other holds.
#[nervix_primitives::test]
async fn a_restore_is_planned_beside_an_operation_that_waits_for_the_whole_class() {
    let node = Node::new(ByteUnit::Mebibyte(64)).await;
    let archive = node.verified(LARGE_KEYS).await;
    let class = nervix_execution::DataKind::Source;
    let operation = node.executor.clone();
    let capacity = operation.budget_capacity(class);
    let mut whole = std::pin::pin!(operation.reserve(class, capacity));
    assert!(
        futures_util::poll!(whole.as_mut()).is_pending(),
        "the operation waits for what the restore's description holds"
    );

    let planned = timeout(PROGRESS, async {
        let (planned, ()) = futures_util::join!(node.plan(archive), async {
            let granted = whole
                .await
                .assured("a running node grants a whole class once it is free");
            drop(granted);
        });
        planned
    })
    .await
    .expect("neither the restore nor the operation waits for what the other holds")
    .assured("the restore is planned");

    assert_eq!(planned.plan.domains.len(), 1);
    drop(planned);
    assert_eq!(node.held_data(), 0);
    node.close();
}

/// Two restores whose descriptions fit the class together, but not beside the keys of either, are
/// planned one after the other.
#[nervix_primitives::test]
async fn two_restores_that_fill_the_class_are_both_planned() {
    let node = Node::new(ByteUnit::Mebibyte(8)).await;
    let first = node.verified(LARGE_KEYS).await;
    let second = node.verified(LARGE_KEYS).await;
    let (_, groups) = archived_keyspace(&first);
    let mut keys = 0_u64;
    for group in groups {
        keys = keys
            .checked_add(group.length)
            .assured("the test keyspace is small");
    }
    assert!(
        node.executor
            .data_memory()
            .available_bytes(nervix_execution::DataKind::Source)
            < keys,
        "neither restore's keys fit beside both descriptions"
    );

    let planned = timeout(PROGRESS, async {
        futures_util::join!(
            async {
                drop(
                    node.plan(first)
                        .await
                        .assured("the first restore is planned"),
                )
            },
            async {
                drop(
                    node.plan(second)
                        .await
                        .assured("the second restore is planned"),
                )
            },
        )
    })
    .await;

    planned.expect("neither restore waits for what the other holds");
    assert_eq!(node.held_data(), 0);
    node.close();
}

/// A keyspace whose keys the class could never hold beside their archive's description is refused
/// before the restore changes anything, rather than waited for.
#[nervix_primitives::test]
async fn a_keyspace_its_class_could_never_hold_beside_the_description_is_refused_at_once() {
    let node = Node::new(ByteUnit::Mebibyte(6)).await;
    let archive = node.verified(LARGE_KEYS).await;

    let refused = timeout(PROGRESS, node.plan(archive))
        .await
        .expect("a size the class could never hold is refused rather than waited for");

    let Err(refusal) = refused else {
        panic!("the class could never hold the description beside the keys");
    };
    assert!(
        matches!(
            refusal.current_context(),
            RestoreRefusal::BranchState { entity, .. } if *entity == deduplicator()
        ),
        "the refusal names the deduplicator: {refusal:?}"
    );
    assert!(
        matches!(
            refusal.downcast_ref::<BranchStateRestoreError>(),
            Some(BranchStateRestoreError::ConversionTooLarge { needed, room }) if needed > room
        ),
        "the refusal names what the keys need and what the node has: {refusal:?}"
    );
    assert_eq!(
        node.held_data(),
        0,
        "a refused restore holds nothing of the class"
    );
    node.close();
}

/// A keyspace's room is counted from the keys its descriptor lists, so a group with more keys is
/// refused before one of them is admitted. Here the full class would otherwise refuse the keys for
/// room, and the restore would wait for a room its keys do not fit.
#[nervix_primitives::test]
async fn a_group_with_more_keys_than_its_descriptor_lists_is_refused_before_they_are_admitted() {
    let node = Node::new(ByteUnit::Mebibyte(64)).await;
    let archive = node.verified(LARGE_KEYS).await;
    let reopened = node
        .service
        .reopen_with_conversion_room(archive, ByteUnit::Mebibyte(3).as_u64())
        .await
        .assured("one archived group and its decode fit beside the description");
    let archive = reopened.archive;
    let plan = node.planned(&archive).await;
    let (archived, groups) = archived_keyspace(&archive);
    let one_listed = DeduplicatorStateDescriptor {
        keys: 1,
        ..archived.clone()
    };
    let room = archive.conversion_room(reopened.conversions);
    let held = node.hold_free_data();

    let failure = timeout(
        PROGRESS,
        prepare_deduplicator_checkpoint(
            node.runtime(),
            &archive,
            &room,
            &one_listed,
            groups,
            &key_schema(),
            node.policy(),
        ),
    )
    .await
    .expect("the group is refused rather than its keys waited for")
    .expect_err("the first group holds two keys where its descriptor lists one");

    assert!(
        matches!(
            failure.current_context(),
            BranchStateRestoreError::KeyCount {
                expected: 1,
                found: 2
            }
        ),
        "the refusal names both counts: {failure:?}"
    );
    drop((held, room, plan, archive));
    assert_eq!(node.held_data(), 0);
    node.close();
}

/// A conversion reads its archived groups within its admitted Data. A class full but for
/// that share never makes a read wait beside it.
#[nervix_primitives::test]
async fn an_archived_section_is_read_within_the_share_its_conversion_holds() {
    let keyspace = Keyspace {
        groups: 1,
        keys_per_group: 4_000,
        text_bytes: 64,
    };
    let node = Node::new(ByteUnit::Mebibyte(64)).await;
    let archive = node.verified(keyspace).await;
    let (_, groups) = archived_keyspace(&archive);
    let description_bytes = node.held_data();
    let group = groups.first().assured("the test keyspace has one group");
    assert!(
        group.length > 2 * node.executor.limits().bulk_chunk_bytes.as_u64(),
        "the section is read in several blocks"
    );
    // Exactly the section: reading it takes no other memory of the class.
    let share = node
        .executor
        .reserve_allowance(nervix_execution::DataKind::Source, group.length)
        .await
        .assured("an untouched class grants the conversion's share");
    let held = node.hold_free_data();

    let read: ChargedBytes = timeout(
        PROGRESS,
        archive.read_bounded_section(&share, group, group.length),
    )
    .await
    .expect("the section is read from the conversion's share instead of waiting beside it")
    .assured("the archived section reads");

    assert_eq!(read.as_ref(), keyspace.section(0).await.as_slice());
    drop((read, share, held));
    assert_eq!(
        node.executor.reserved(nervix_execution::DataKind::Source),
        description_bytes,
        "the read returns every byte besides the archive's description"
    );
    drop(archive);
    assert_eq!(node.held_data(), 0);
    node.close();
}

/// A chunk of a checkpoint sent to another node gives its charge back before its request asks for
/// the bulk memory its encoding takes: with room for one of the two, the request would otherwise
/// wait for what its own chunk holds.
#[nervix_primitives::test]
async fn a_chunk_sent_to_another_node_holds_no_bulk_memory_while_its_request_is_encoded() {
    let node = Node::new(ByteUnit::Mebibyte(64)).await;
    let chunk = node.executor.limits().bulk_chunk_bytes.as_u64();
    let chunk_length = usize::try_from(chunk).assured("a bulk chunk fits the address space");
    let mut written = vec![3_u8; chunk_length];
    written.extend(vec![5_u8; chunk_length]);
    let artifact = node.staged(written).await;

    let Ok(payload) = read_sent_chunk(artifact, chunk, chunk).await else {
        panic!("the staged chunk reads");
    };

    assert_eq!(payload, vec![5_u8; chunk_length]);
    assert_eq!(
        node.executor.reserved(nervix_execution::DataKind::Source),
        0,
        "the request's encoding has the whole class to itself"
    );
    node.close();
}
