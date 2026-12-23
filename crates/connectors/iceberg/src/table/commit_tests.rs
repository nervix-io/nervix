//! What an Iceberg commit charges the bulk memory class for, which staged batches it publishes,
//! and which staging files hold them, driven through the emitter against Iceberg's in-memory
//! catalog.
//!
//! Layer: test harness.
//! - **Owns.** The in-memory catalog and the table the fixture emitter commits to, a catalog that
//!   refuses the first append without applying it, a catalog that suspends the emitter at its first
//!   wait after each append it applied, the acknowledgements each test counts, an executor whose
//!   bulk class holds a chosen capacity, and the commits, encryption keys, give-ups and ended
//!   commits each test drives.
//! - **Depends on.** The emitter beside it, Iceberg's in-memory catalog, its table commits and
//!   schema types, Arrow, the executor's configuration and reservations, `error-stack`'s frames,
//!   `futures-util`'s streams and the primitives boundary's atomics.
//! - **Must not know.** A REST catalog, an object store, when the host commits or the retry policy
//!   it applies, or another connector implementation.

use ::iceberg::{
    MemoryCatalog, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
    memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder},
    spec::{NestedField, PrimitiveType, Schema, Type},
};
use arrow_array::{Int64Array, StringArray};
use arrow_schema::Field;
use error_stack::{AttachmentKind, FrameKind};
use futures_util::TryStreamExt as _;
use nervix_execution::{ExecutionConfig, Reservation};
use nervix_primitives::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;

const NAMESPACE: &str = "nervix";
const TABLE: &str = "notifications";

/// What one acknowledgement handover was resolved as.
#[derive(Default)]
struct RecordedAcknowledgements {
    acknowledged: AtomicUsize,
    rejected: AtomicUsize,
}

impl RecordedAcknowledgements {
    fn acknowledged(&self) -> usize {
        self.acknowledged.load(Ordering::Acquire)
    }

    fn rejected(&self) -> usize {
        self.rejected.load(Ordering::Acquire)
    }
}

/// One acknowledgement handover the emitter holds, recording how it was resolved.
struct RecordedHandover(StdArc<RecordedAcknowledgements>);

impl EmitterRecordAcknowledgementServices for RecordedHandover {
    fn acknowledge(&self) {
        self.0.acknowledged.fetch_add(1, Ordering::AcqRel);
    }

    fn keep_alive(&self) {}

    fn reject(&self, _reason: String) {
        self.0.rejected.fetch_add(1, Ordering::AcqRel);
    }

    fn is_empty(&self) -> bool {
        false
    }
}

/// How the fixture catalog answers each append it is asked to commit.
#[async_trait::async_trait]
trait AppendScript: std::fmt::Debug + Send + Sync {
    /// Answers `commit`, which `catalog` applies wherever the script lets it.
    async fn append(&self, catalog: &MemoryCatalog, commit: TableCommit) -> IcebergResult<Table>;
}

/// Refuses the first append without applying it, with `failure`, as a catalog outage does, and
/// applies every later one.
#[derive(Debug)]
struct RefuseFirstAppend {
    refused: AtomicBool,
    failure: IcebergErrorKind,
}

#[async_trait::async_trait]
impl AppendScript for RefuseFirstAppend {
    async fn append(&self, catalog: &MemoryCatalog, commit: TableCommit) -> IcebergResult<Table> {
        if !self.refused.swap(true, Ordering::AcqRel) {
            return Err(IcebergError::new(
                self.failure,
                "the fixture catalog refuses its first append",
            ));
        }
        catalog.update_table(commit).await
    }
}

/// Applies every append, then spends what is left of the committing task's cooperative budget. The
/// emitter's first wait after it learns that the catalog applied the append therefore suspends it
/// there, which is where a drop or a stop deadline ends a commit that already has its outcome.
#[cfg(not(feature = "shuttle"))]
#[derive(Debug)]
struct SuspendAfterAppend {
    applied: AtomicBool,
}

#[cfg(not(feature = "shuttle"))]
#[async_trait::async_trait]
impl AppendScript for SuspendAfterAppend {
    async fn append(&self, catalog: &MemoryCatalog, commit: TableCommit) -> IcebergResult<Table> {
        let table = catalog.update_table(commit).await?;
        self.applied.store(true, Ordering::Release);
        spend_cooperative_budget().await;
        Ok(table)
    }
}

/// Spends what is left of the running task's cooperative budget, so the task's next cooperative
/// wait suspends it, however quickly the file system or a catalog answers.
#[cfg(not(feature = "shuttle"))]
async fn spend_cooperative_budget() {
    std::future::poll_fn(|context| {
        // 300 polls exceed a native task's budget.
        let spent = (0..300).any(|_| {
            let mut unit = std::pin::pin!(nervix_primitives::task::consume_budget());
            unit.as_mut().poll(context).is_pending()
        });
        assert!(spent, "300 cooperative waits spend a task's whole budget");
        std::task::Poll::Ready(())
    })
    .await;
}

/// Iceberg's in-memory catalog, answering each append as its script says.
#[derive(Debug)]
struct ScriptedCatalog<A> {
    inner: MemoryCatalog,
    appends: A,
}

impl ScriptedCatalog<RefuseFirstAppend> {
    /// The in-memory catalog, refusing its first append with `failure`.
    async fn refusing_first_append(failure: IcebergErrorKind) -> Self {
        Self {
            inner: memory_catalog().await,
            appends: RefuseFirstAppend {
                refused: AtomicBool::new(false),
                failure,
            },
        }
    }
}

#[cfg(not(feature = "shuttle"))]
impl ScriptedCatalog<SuspendAfterAppend> {
    /// The in-memory catalog, suspending the emitter at its first wait after each append it
    /// applied.
    async fn suspending_after_appends() -> Self {
        Self {
            inner: memory_catalog().await,
            appends: SuspendAfterAppend {
                applied: AtomicBool::new(false),
            },
        }
    }

    /// Whether the catalog has applied an append.
    fn applied_an_append(&self) -> bool {
        self.appends.applied.load(Ordering::Acquire)
    }
}

#[async_trait::async_trait]
impl<A: AppendScript> Catalog for ScriptedCatalog<A> {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> IcebergResult<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "iceberg's Catalog trait fixes namespace properties to the standard library's map"
    )]
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: std::collections::HashMap<String, String>,
    ) -> IcebergResult<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> IcebergResult<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> IcebergResult<bool> {
        self.inner.namespace_exists(namespace).await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "iceberg's Catalog trait fixes namespace properties to the standard library's map"
    )]
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: std::collections::HashMap<String, String>,
    ) -> IcebergResult<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> IcebergResult<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> IcebergResult<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> IcebergResult<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> IcebergResult<Table> {
        self.inner.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> IcebergResult<()> {
        self.inner.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> IcebergResult<()> {
        self.inner.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> IcebergResult<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> IcebergResult<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> IcebergResult<Table> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> IcebergResult<Table> {
        self.appends.append(&self.inner, commit).await
    }
}

pub(super) async fn memory_catalog() -> MemoryCatalog {
    MemoryCatalogBuilder::default()
        .load(
            "memory",
            [(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                "memory://warehouse".to_string(),
            )]
            .into_iter()
            .collect(),
        )
        .await
        .assured("the in-memory catalog takes a warehouse location")
}

fn table_ident() -> TableIdent {
    TableIdent::new(
        NamespaceIdent::new(NAMESPACE.to_string()),
        TABLE.to_string(),
    )
}

/// The table the fixture emitter appends to, with the mapped columns `user_id` and `action`.
async fn create_table(catalog: &dyn Catalog) -> Table {
    let namespace = NamespaceIdent::new(NAMESPACE.to_string());
    catalog
        .create_namespace(&namespace, Default::default())
        .await
        .assured("the in-memory catalog creates the namespace");
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "user_id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "action", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .assured("the fixture schema is valid");
    catalog
        .create_table(
            &namespace,
            TableCreation::builder()
                .name(TABLE.to_string())
                .schema(schema)
                .build(),
        )
        .await
        .assured("the in-memory catalog creates the table")
}

fn mapped_schema() -> StdArc<arrow_schema::Schema> {
    StdArc::new(arrow_schema::Schema::new(vec![
        Field::new("user_id", DataType::Int64, true),
        Field::new("action", DataType::Utf8, true),
    ]))
}

/// An emitter over `catalog`'s fixture table that stages through `executor`.
async fn fixture_emitter(catalog: StdArc<dyn Catalog>, executor: Executor) -> IcebergTableEmitter {
    let table = create_table(catalog.as_ref()).await;
    IcebergTableEmitter {
        host: nervix_connector_fake::FakeEmitterHost::on(executor.clone()).host(),
        destination: IcebergCatalogTable {
            namespace: nervix_models::IcebergNamespace::parse(NAMESPACE)
                .assured("the fixture namespace is valid"),
            table: IcebergTableName::parse(TABLE).assured("the fixture table name is valid"),
            location: table.metadata().location().to_string(),
        },
        client: Some(IcebergTableEmitterClient {
            catalog,
            table,
            file_name_prefix: "commit-memory".to_string(),
            data_file_sequence: 0,
            needs_verification: false,
        }),
        prepared: None,
        commit_state: IcebergCommitState::default(),
        staged_schema: IcebergTableEmitter::staged_arrow_schema(&mapped_schema())
            .assured("the fixture's mapped columns are distinct"),
        commit_policy: IcebergCommitPolicy {
            interval: Duration::from_secs(60),
            max_size: 1 << 20,
        },
        batch_policy: None,
        staging_dir: tempfile::tempdir().assured("the staging directory is created"),
        executor,
        staging_sequence: 0,
        staging_files: BTreeMap::new(),
        appending_to: None,
        staged_batches: Vec::new(),
        staged_rows: 0,
        staged_bytes: 0,
        staging_removal_hold: ConfiguredStagingRemovalHold::default(),
    }
}

/// Stage the rows `user_ids` as one carrier, handing the emitter `acknowledgements` to resolve.
async fn stage(
    connector: &mut IcebergTableEmitter,
    user_ids: &[i64],
    acknowledgements: &StdArc<RecordedAcknowledgements>,
) {
    stage_carriers(connector, &[user_ids], acknowledgements).await;
}

/// The mapped rows of one carrier holding `user_ids`.
fn carrier_batch(user_ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        mapped_schema(),
        vec![
            StdArc::new(Int64Array::from(user_ids.to_vec())),
            StdArc::new(StringArray::from(vec!["staged"; user_ids.len()])),
        ],
    )
    .assured("the columns match the mapped schema")
}

/// Stage one write of a carrier for each of `carriers`, each holding its `user_ids` and handing
/// the emitter its own acknowledgements in `acknowledgements` to resolve.
async fn stage_carriers(
    connector: &mut IcebergTableEmitter,
    carriers: &[&[i64]],
    acknowledgements: &StdArc<RecordedAcknowledgements>,
) {
    let batches = carriers
        .iter()
        .map(|user_ids| carrier_batch(user_ids))
        .collect::<Vec<_>>();
    let selected_rows = carriers
        .iter()
        .map(|user_ids| (0..user_ids.len()).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let mut mapped = Vec::with_capacity(carriers.len());
    for (batch_index, (batch, selected_rows)) in batches.iter().zip(&selected_rows).enumerate() {
        mapped.push(MappedEmitterCarrier {
            batch_index,
            batch,
            selected_rows,
            occurred_at: Timestamp::from_unix_nanos(1),
            acknowledgements: Some(EmitterRecordAcknowledgements::new(RecordedHandover(
                StdArc::clone(acknowledgements),
            ))),
        });
    }
    let target_columns = vec!["user_id".to_string(), "action".to_string()];
    let outcome = connector
        .publish(MappedEmitterRows {
            target_columns: &target_columns,
            carriers: mapped,
        })
        .await;
    assert!(
        !outcome.has_infrastructure_error(),
        "the emitter stages every row it is handed"
    );
}

/// How many files the emitter's staging directory holds.
fn staging_files(connector: &IcebergTableEmitter) -> usize {
    std::fs::read_dir(connector.staging_dir.path())
        .assured("the fixture's staging directory exists while its emitter does")
        .count()
}

/// Every `user_id` the fixture table holds, in order.
async fn committed_user_ids(catalog: &dyn Catalog) -> Vec<i64> {
    let table = catalog
        .load_table(&table_ident())
        .await
        .assured("the fixture table exists");
    let mut user_ids = Vec::new();
    // A table no commit appended to has no snapshot to scan.
    if table.metadata().current_snapshot().is_none() {
        return user_ids;
    }
    let batches: Vec<RecordBatch> = table
        .scan()
        .select_all()
        .build()
        .assured("the fixture table can be scanned")
        .to_arrow()
        .await
        .assured("the scan reads the fixture table")
        .try_collect()
        .await
        .assured("every data file of the fixture table is readable");
    for batch in batches {
        let column = batch
            .column_by_name("user_id")
            .assured("every row the emitter appends has a user_id column");
        let column = column
            .as_any()
            .downcast_ref::<Int64Array>()
            .assured("user_id is written as a long");
        user_ids.extend(column.iter().flatten());
    }
    user_ids.sort_unstable();
    user_ids
}

/// The data files the fixture table's only snapshot appended.
async fn appended_data_files(catalog: &dyn Catalog) -> String {
    let table = catalog
        .load_table(&table_ident())
        .await
        .assured("the fixture table exists");
    let snapshots = table.metadata().snapshots().collect::<Vec<_>>();
    assert_eq!(snapshots.len(), 1, "one commit appends one snapshot");
    let snapshot = snapshots
        .first()
        .assured("the assertion above found exactly one snapshot");
    snapshot
        .summary()
        .additional_properties
        .get("added-data-files")
        .assured("an append's summary counts the data files it added")
        .clone()
}

/// Hold every byte of `executor`'s bulk class but `room`.
fn hold_bulk_memory_leaving(executor: &Executor, room: u64) -> Reservation {
    let memory = executor.memory(MemoryClass::Bulk);
    let free = memory
        .capacity_bytes
        .checked_sub(memory.reserved_bytes)
        .assured("a budget never reserves more than its capacity");
    let held = free
        .checked_sub(room)
        .assured("the fixture leaves at most what is free");
    executor
        .try_reserve(MemoryClass::Bulk, held)
        .assured("the fixture takes memory that is free")
}

/// An executor whose bulk class holds `capacity` bytes.
fn executor_with_bulk_capacity(capacity: u64) -> Executor {
    let mut config = ExecutionConfig::default();
    config.budgets.bulk = ubyte::ByteUnit::from(capacity);
    // The bulk class must hold one sealed snapshot section beside one transfer chunk.
    config.limits.snapshot_section_bytes = ubyte::ByteUnit::from(64_u64);
    config.limits.snapshot_header_bytes = ubyte::ByteUnit::from(64_u64);
    config.limits.bulk_chunk_bytes = ubyte::ByteUnit::from(64_u64);
    Executor::new(config).assured("a bulk class above 256 bytes holds the fixture's limits")
}

/// The description a failure gives itself, which an emitter shows as its transient error.
pub(super) fn description<C>(report: &Report<C>) -> Option<String> {
    report.frames().find_map(|frame| match frame.kind() {
        FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
            Some(attachment.to_string())
        }
        FrameKind::Context(_) | FrameKind::Attachment(_) => None,
    })
}

/// A commit the bulk class has no room for waits for room, holding nothing of the class, and
/// the emitter shows the wait as its transient status. Its staged rows and acknowledgements stay
/// as they were while it waits; once room frees it commits, clears the status and returns its
/// whole charge.
#[nervix_primitives::test]
async fn a_commit_the_bulk_class_has_no_room_for_waits_showing_its_wait_and_commits_once_room_frees()
 {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let executor = Executor::default();
    let host = nervix_connector_fake::FakeEmitterHost::on(executor.clone());
    let mut connector = fixture_emitter(StdArc::clone(&catalog), executor.clone()).await;
    connector.host = host.host();
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[1, 2], &acknowledgements).await;
    let staged = connector.staged_bytes;
    let short_by_one = staged
        .checked_sub(1)
        .assured("a staged batch holds at least its message header");
    let held = hold_bulk_memory_leaving(&executor, short_by_one);

    let report = {
        let mut commit = std::pin::pin!(connector.commit());
        let first = std::future::poll_fn(|context| {
            std::task::Poll::Ready(std::future::Future::poll(commit.as_mut(), context))
        })
        .await;
        assert!(
            first.is_pending(),
            "a class one byte short of the staged batch holds the commit back instead of refusing \
             it"
        );
        assert_eq!(
            host.observations().transient_error,
            Some(format!(
                "Iceberg commit waits for room in the bulk memory class for {staged} staged bytes"
            )),
            "the emitter shows the wait while it lasts"
        );
        assert_eq!(acknowledgements.acknowledged(), 0);
        assert_eq!(acknowledgements.rejected(), 0);
        assert_eq!(
            committed_user_ids(catalog.as_ref()).await,
            Vec::<i64>::new()
        );
        // A queued charge is assigned the room the class frees as it waits, so the class counts
        // that room toward it, but the commit's charge is not granted while it waits.
        assert!(
            executor.memory(MemoryClass::Bulk).reserved_bytes < held.bytes() + staged,
            "a waiting commit holds no charge of its own"
        );
        drop(held);
        nervix_primitives::time::timeout(Duration::from_secs(60), commit)
            .await
            .assured("the freed room reaches the waiting commit")
            .assured("a class with room for the staged bytes admits the commit")
            .assured("the commit publishes the staged rows")
    };

    assert_eq!(report.messages, 2);
    assert_eq!(report.bytes, staged);
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![1, 2]);
    assert_eq!(acknowledgements.acknowledged(), 1);
    assert_eq!(acknowledgements.rejected(), 0);
    assert!(connector.staged_batches.is_empty());
    assert_eq!(connector.staged_bytes, 0);
    assert_eq!(
        host.observations().transient_error,
        None,
        "the emitter clears the wait once the commit has its charge"
    );
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        0,
        "the commit returns its whole charge"
    );
}

#[nervix_primitives::test]
async fn a_staged_total_larger_than_the_bulk_class_commits_in_groups_within_one_snapshot() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    for user_id in [1, 2, 3] {
        stage(&mut connector, &[user_id], &acknowledgements).await;
    }
    let batch_bytes = connector
        .staged_batches
        .iter()
        .map(IcebergStagedBatch::bytes)
        .max()
        .assured("three batches are staged");
    // Two staged batches fit the class together and the third does not.
    let two_batches = batch_bytes
        .checked_mul(2)
        .assured("a staged batch of one row is small");
    let capacity = two_batches
        .checked_add(batch_bytes / 2)
        .assured("a staged batch of one row is small");
    let executor = executor_with_bulk_capacity(capacity);
    connector.executor = executor.clone();

    let report = connector
        .commit()
        .await
        .assured("a staged total larger than the class is committed")
        .assured("the commit publishes the staged rows");

    assert_eq!(report.messages, 3);
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![1, 2, 3]);
    assert_eq!(
        appended_data_files(catalog.as_ref()).await,
        "2",
        "the two groups the class could load write their own data files into the one append"
    );
    assert_eq!(acknowledgements.acknowledged(), 3);
    assert!(connector.staged_batches.is_empty());
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

#[nervix_primitives::test]
async fn a_staged_batch_larger_than_the_whole_bulk_class_waits_and_commits_once_the_whole_class_is_free()
 {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[1, 2, 3, 4, 5, 6, 7, 8], &acknowledgements).await;
    let staged = connector.staged_bytes;
    let capacity = staged
        .checked_sub(1)
        .assured("a staged batch holds at least its message header");
    let executor = executor_with_bulk_capacity(capacity);
    connector.executor = executor.clone();
    // Other bulk work holds one byte, so the class is short of the whole of itself.
    let all_but_one = capacity
        .checked_sub(1)
        .assured("the fixture's class holds more than one byte");
    let held = hold_bulk_memory_leaving(&executor, all_but_one);
    let host = nervix_connector_fake::FakeEmitterHost::on(executor.clone());
    connector.host = host.host();

    let report = {
        let mut commit = std::pin::pin!(connector.commit());
        let first = std::future::poll_fn(|context| {
            std::task::Poll::Ready(std::future::Future::poll(commit.as_mut(), context))
        })
        .await;
        assert!(
            first.is_pending(),
            "a staged batch larger than the class waits until the whole class is free"
        );
        assert_eq!(
            host.observations().transient_error,
            Some(format!(
                "Iceberg commit waits for the whole bulk memory class of {capacity} bytes for a \
                 staged batch of {staged} bytes"
            ))
        );
        assert_eq!(acknowledgements.acknowledged(), 0);
        assert_eq!(acknowledgements.rejected(), 0);
        assert_eq!(
            committed_user_ids(catalog.as_ref()).await,
            Vec::<i64>::new()
        );
        // A queued charge is assigned the room the class frees as it waits, so the class counts
        // that room toward it, but the commit's charge is not granted while it waits.
        assert!(
            executor.memory(MemoryClass::Bulk).reserved_bytes < held.bytes() + capacity,
            "a waiting commit holds no charge of its own"
        );
        // The whole class is free now, and the batch is read charged with all of it.
        drop(held);
        nervix_primitives::time::timeout(Duration::from_secs(60), commit)
            .await
            .assured("the freed class reaches the waiting commit")
            .assured("a free class admits a staged batch larger than itself")
            .assured("the commit publishes the staged rows")
    };

    assert_eq!(report.messages, 8);
    assert_eq!(report.bytes, staged);
    assert_eq!(
        committed_user_ids(catalog.as_ref()).await,
        vec![1, 2, 3, 4, 5, 6, 7, 8]
    );
    assert_eq!(acknowledgements.acknowledged(), 1);
    assert_eq!(acknowledgements.rejected(), 0);
    assert!(connector.staged_batches.is_empty());
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        0,
        "the commit returns its whole charge"
    );
}

/// Declares in the fixture table the master key its files are encrypted under.
async fn declare_encryption_key(catalog: &dyn Catalog) {
    let table = catalog
        .load_table(&table_ident())
        .await
        .assured("the fixture table exists");
    let transaction = Transaction::new(&table);
    let declaration = transaction.update_table_properties().set(
        TableProperties::PROPERTY_ENCRYPTION_KEY_ID.to_string(),
        "fixture-master-key".to_string(),
    );
    declaration
        .apply(transaction)
        .assured("a property update applies to the fixture table")
        .commit(catalog)
        .await
        .assured("the in-memory catalog records the table property");
}

#[nervix_primitives::test]
async fn a_table_that_declares_an_encryption_key_refuses_the_commit_and_keeps_its_staged_rows() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[1, 2], &acknowledgements).await;
    declare_encryption_key(catalog.as_ref()).await;

    let refused = connector
        .commit()
        .await
        .err()
        .assured("the emitter writes no encrypted files, so it refuses an encrypted table");

    assert_eq!(
        refused.current_context(),
        &EmitterWriteError::Commit {
            connector: IcebergTableEmitter::connector_name()
        }
    );
    assert_eq!(
        description(&refused),
        Some(
            "the Iceberg table declares an encryption key, and the emitter writes no encrypted \
             files"
                .to_string()
        )
    );
    assert_eq!(
        connector
            .client
            .as_ref()
            .assured("the fixture client is connected")
            .data_file_sequence,
        0,
        "a refused table receives no data file"
    );
    assert_eq!(
        committed_user_ids(catalog.as_ref()).await,
        Vec::<i64>::new()
    );
    assert_eq!(connector.staged_rows, 2);
    assert_eq!(
        staging_files(&connector),
        1,
        "a refused commit keeps its staging file"
    );
    assert_eq!(acknowledgements.acknowledged(), 0);
    assert_eq!(acknowledgements.rejected(), 0);
}

#[nervix_primitives::test]
async fn verification_names_the_configured_and_registered_locations() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let registered = connector.destination.location.clone();
    let configured = "memory://warehouse/another-location";
    connector.destination.location = configured.to_string();
    connector
        .client
        .as_mut()
        .assured("the fixture has opened its catalog")
        .needs_verification = true;

    let failure = connector
        .verify_entity()
        .assured("the host verifies the destination before marking it ready")
        .await
        .expect_err("the catalog points to a different location");
    assert_eq!(
        failure.current_context(),
        &connector.destination.incompatible()
    );
    let description = nervix_connector::EntityVerificationError::description(&failure)
        .assured("the verification has a description");
    assert!(description.contains(&registered), "{description}");
    assert!(description.contains(configured), "{description}");
    assert!(connector.needs_resume());
}

#[nervix_primitives::test]
async fn a_missing_table_answer_requires_verification_before_retrying_the_staged_commit() {
    let catalog: StdArc<dyn Catalog> =
        StdArc::new(ScriptedCatalog::refusing_first_append(IcebergErrorKind::TableNotFound).await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[41], &acknowledgements).await;
    assert!(connector.verify_entity().is_none());

    let failure = connector
        .commit()
        .await
        .expect_err("the catalog answers that the destination is missing");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: IcebergTableEmitter::connector_name()
        }
    );
    assert_eq!(
        failure.downcast_ref::<MissingExternalEntity>(),
        Some(&connector.destination.table_entity())
    );
    assert_eq!(acknowledgements.acknowledged(), 0);
    assert_eq!(acknowledgements.rejected(), 0);
    assert!(connector.needs_resume());

    assert_eq!(
        connector
            .resume()
            .await
            .assured("the catalog remains connected"),
        EmitterResume::Ready
    );
    connector
        .verify_entity()
        .assured("the next readiness attempt verifies the table")
        .await
        .assured("the catalog holds the provisioned table again");
    assert!(!connector.needs_resume());
    assert!(connector.verify_entity().is_none());

    connector
        .commit()
        .await
        .assured("the verified table accepts the retained commit");
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![41]);
    assert_eq!(acknowledgements.acknowledged(), 1);
    assert_eq!(acknowledgements.rejected(), 0);
}

#[nervix_primitives::test]
async fn verifying_a_table_at_another_location_reports_the_setup_mismatch() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(catalog, Executor::default()).await;
    connector.destination.location = "memory://warehouse/another-location".to_string();
    connector
        .client
        .as_mut()
        .assured("the fixture has a retained client")
        .needs_verification = true;

    let failure = connector
        .verify_entity()
        .assured("the emitter verifies the destination")
        .await
        .expect_err("the catalog and configured locations differ");
    assert_eq!(
        failure.current_context(),
        &connector.destination.incompatible()
    );
    assert!(failure.contains::<super::catalog_table::IcebergLocationMismatch>());
    assert!(connector.needs_resume());
}

#[nervix_primitives::test]
async fn verification_after_table_replacement_writes_new_files_from_the_staged_rows() {
    let catalog: StdArc<dyn Catalog> =
        StdArc::new(ScriptedCatalog::refusing_first_append(IcebergErrorKind::TableNotFound).await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[42], &acknowledgements).await;
    let failure = connector
        .commit()
        .await
        .expect_err("the first append fails after writing its data file");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: IcebergTableEmitter::connector_name()
        }
    );
    let preparation = connector
        .commit_state
        .preparation
        .as_ref()
        .assured("the failed append retains its preparation");
    assert!(preparation.is_written());
    let append_id = preparation.append_id();

    catalog
        .drop_table(&table_ident())
        .await
        .assured("the operator drops the missing table");
    catalog
        .drop_namespace(table_ident().namespace())
        .await
        .assured("the operator replaces its empty namespace");
    create_table(catalog.as_ref()).await;

    connector
        .verify_entity()
        .assured("the missing table requires verification")
        .await
        .assured("the replacement has the configured location and schema");
    let preparation = connector
        .commit_state
        .preparation
        .as_ref()
        .assured("verification retains the commit identity");
    assert_eq!(preparation.append_id(), append_id);
    assert_eq!(preparation.unwritten(), 0..1);
    assert!(preparation.data_files().is_empty());
    assert_eq!(connector.staged_rows, 1);
    assert_eq!(acknowledgements.acknowledged(), 0);
    connector
        .commit()
        .await
        .assured("the replacement accepts a fresh append");
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![42]);
    assert_eq!(acknowledgements.acknowledged(), 1);
}

#[nervix_primitives::test]
async fn rows_staged_after_a_refused_append_are_written_before_they_are_acknowledged() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(
        ScriptedCatalog::refusing_first_append(IcebergErrorKind::CatalogCommitConflicts).await,
    );
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let observations = nervix_connector_fake::FakeEmitterHost::on(connector.executor.clone());
    connector.host = observations.host();
    let first = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[1, 2], &first).await;
    let refused = connector
        .commit()
        .await
        .err()
        .assured("the fixture catalog refuses the first append");
    assert_eq!(
        refused.current_context(),
        &EmitterWriteError::Commit {
            connector: IcebergTableEmitter::connector_name()
        }
    );
    assert_eq!(
        committed_user_ids(catalog.as_ref()).await,
        Vec::<i64>::new()
    );

    // The host stages what its buffer gathered before it retries the commit.
    let measured = observations.observations();
    assert_eq!(measured.payloads.len(), 1);
    assert_eq!(measured.payloads[0].source_messages, 2);
    assert!(measured.payloads[0].encoded_bytes > 0);
    let second = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[3], &second).await;
    let report = connector
        .commit()
        .await
        .assured("the catalog accepts the retried append")
        .assured("the retry publishes the staged rows");

    assert_eq!(report.messages, 3);
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![1, 2, 3]);
    assert_eq!(first.acknowledged(), 1);
    assert_eq!(second.acknowledged(), 1);
    assert_eq!(first.rejected() + second.rejected(), 0);
    assert!(connector.staged_batches.is_empty());
    assert_eq!(connector.staged_rows, 0);
    let retried = observations.observations();
    assert_eq!(retried.payloads.len(), 2);
    assert_eq!(retried.payloads[0], measured.payloads[0]);
    assert_eq!(retried.payloads[1].source_messages, 1);
}

#[nervix_primitives::test]
async fn every_batch_staged_before_a_commit_begins_shares_one_staging_file() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());

    // One write of three carriers, as a flush of three source batches hands it over, and a second
    // write, as the next flush does.
    stage_carriers(&mut connector, &[&[1], &[2, 3], &[4]], &acknowledgements).await;
    stage(&mut connector, &[5], &acknowledgements).await;

    assert_eq!(
        staging_files(&connector),
        1,
        "every batch staged before a commit begins is appended to one staging file"
    );
    assert_eq!(connector.staged_rows, 5);
    let report = connector
        .commit()
        .await
        .assured("the in-memory catalog accepts the append")
        .assured("the commit publishes the staged rows");
    assert_eq!(report.messages, 5);
    assert_eq!(
        committed_user_ids(catalog.as_ref()).await,
        vec![1, 2, 3, 4, 5]
    );
    assert_eq!(
        appended_data_files(catalog.as_ref()).await,
        "1",
        "the rows of every staged batch the class holds together share one data file"
    );
    assert_eq!(acknowledgements.acknowledged(), 4);
    assert_eq!(acknowledgements.rejected(), 0);
    assert_eq!(
        staging_files(&connector),
        0,
        "a commit removes the staging file it published"
    );

    // Rows staged after that commit start a staging file of their own.
    stage(&mut connector, &[6], &acknowledgements).await;
    assert_eq!(staging_files(&connector), 1);
}

#[nervix_primitives::test]
async fn a_commit_that_began_seals_its_staging_file_and_later_rows_start_another() {
    let catalog: StdArc<dyn Catalog> =
        StdArc::new(ScriptedCatalog::refusing_first_append(IcebergErrorKind::Unexpected).await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let first = StdArc::new(RecordedAcknowledgements::default());
    stage_carriers(&mut connector, &[&[1], &[2]], &first).await;
    let refused = connector
        .commit()
        .await
        .err()
        .assured("the fixture catalog refuses the first append");
    assert_eq!(
        refused.current_context(),
        &EmitterWriteError::Commit {
            connector: IcebergTableEmitter::connector_name()
        }
    );

    // The refused commit covers the file it began with, so what the host stages before it retries
    // is appended to a new file that a commit of its own publishes.
    let second = StdArc::new(RecordedAcknowledgements::default());
    stage_carriers(&mut connector, &[&[3], &[4]], &second).await;
    assert_eq!(staging_files(&connector), 2);
    let report = connector
        .commit()
        .await
        .assured("the catalog accepts the retried append")
        .assured("the retry publishes the staged rows");

    assert_eq!(report.messages, 4);
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![1, 2, 3, 4]);
    assert_eq!(first.acknowledged(), 2);
    assert_eq!(second.acknowledged(), 2);
    assert_eq!(staging_files(&connector), 0);
}

#[test]
fn a_load_group_reads_one_span_from_each_staging_file_it_takes_batches_from() {
    let staged = |file: u64, range: Range<u64>| IcebergStagedBatch {
        file,
        range,
        rows: 1,
        acknowledgements: None,
        domain_timestamp: Timestamp::from_unix_nanos(1),
    };
    let staging_file = |path: &str, end: u64, batches: usize| IcebergStagingFile {
        path: PathBuf::from(path),
        schema_end: 64,
        end,
        batches,
    };
    let files = BTreeMap::from([
        (1, staging_file("staging-1.arrow", 300, 2)),
        (2, staging_file("staging-2.arrow", 164, 1)),
    ]);
    let group = [staged(1, 64..200), staged(1, 200..300), staged(2, 64..164)];

    assert_eq!(
        IcebergTableEmitter::staged_spans(&files, &group),
        vec![
            staging::Span {
                path: PathBuf::from("staging-1.arrow"),
                schema_end: 64,
                bytes: 64..300,
                batches: 2,
            },
            staging::Span {
                path: PathBuf::from("staging-2.arrow"),
                schema_end: 64,
                bytes: 64..164,
                batches: 1,
            },
        ]
    );
    assert_eq!(
        IcebergTableEmitter::staged_spans(&files, &group[1..2]),
        vec![staging::Span {
            path: PathBuf::from("staging-1.arrow"),
            schema_end: 64,
            bytes: 200..300,
            batches: 1,
        }]
    );
}

/// Giving up a staged commit drops every staged batch with its staging file and hands back the
/// acknowledgements the batches retained, unresolved, for the host to report. The emitter then
/// stages nothing, and a commit after it publishes nothing it dropped.
#[nervix_primitives::test]
async fn giving_up_the_staged_rows_drops_their_staging_file_and_returns_their_acknowledgements() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let executor = Executor::default();
    let mut connector = fixture_emitter(StdArc::clone(&catalog), executor.clone()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage_carriers(&mut connector, &[&[1, 2], &[3]], &acknowledgements).await;
    assert_eq!(staging_files(&connector), 1);

    let abandoned = connector
        .abandon_staged()
        .await
        .assured("staged rows hand their acknowledgements back when they are given up");

    assert!(connector.staged_batches.is_empty());
    assert_eq!(connector.staged_rows, 0);
    assert_eq!(connector.staged_bytes, 0);
    assert_eq!(connector.staged_messages(), 0);
    assert_eq!(
        staging_files(&connector),
        0,
        "giving the staged rows up removes the staging file that held them"
    );
    assert_eq!(acknowledgements.acknowledged(), 0);
    assert_eq!(
        acknowledgements.rejected(),
        0,
        "the connector leaves resolving the handed-back acknowledgements to the host"
    );
    abandoned.reject("gave up after 0s of retries".to_string());
    assert_eq!(
        acknowledgements.rejected(),
        2,
        "the host resolves every carrier's acknowledgement it was handed back"
    );
    assert!(
        connector.abandon_staged().await.is_none(),
        "an emitter that stages nothing gives nothing up"
    );
    let report = connector
        .commit()
        .await
        .assured("a commit with nothing staged has nothing to fail on");
    assert!(report.is_none());
    assert_eq!(
        committed_user_ids(catalog.as_ref()).await,
        Vec::<i64>::new()
    );
}

/// Polls the emitter's commit until the catalog has applied its append and the emitter waits after
/// learning so, and ends the commit at that wait, as a drop or a stop deadline ends it.
#[cfg(not(feature = "shuttle"))]
async fn end_commit_after_its_append(
    connector: &mut IcebergTableEmitter,
    catalog: &ScriptedCatalog<SuspendAfterAppend>,
) {
    {
        let mut commit = std::pin::pin!(connector.commit());
        std::future::poll_fn(|context| {
            let polled = commit.as_mut().poll(context);
            assert!(
                polled.is_pending(),
                "the emitter waits again after the catalog applied its append"
            );
            if catalog.applied_an_append() {
                return std::task::Poll::Ready(());
            }
            std::task::Poll::Pending
        })
        .await;
    }
    assert!(
        connector.commit_state.preparation.is_none(),
        "the commit ended after the emitter took the catalog's answer"
    );
}

/// A drop can end a commit that the catalog applied while the emitter removes the staging files of
/// what it published. By then every acknowledgement that commit published is resolved as done,
/// once, and the drop finds none of its rows still staged to count as undelivered.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_drop_while_a_commit_removes_its_staging_files_finds_its_rows_acknowledged() {
    let catalog = StdArc::new(ScriptedCatalog::suspending_after_appends().await);
    let committing: StdArc<dyn Catalog> =
        StdArc::<ScriptedCatalog<SuspendAfterAppend>>::clone(&catalog);
    let mut connector = fixture_emitter(committing, Executor::default()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage_carriers(&mut connector, &[&[1, 2], &[3]], &acknowledgements).await;

    end_commit_after_its_append(&mut connector, &catalog).await;

    assert_eq!(
        committed_user_ids(catalog.as_ref()).await,
        vec![1, 2, 3],
        "the catalog applied the commit"
    );
    assert_eq!(
        acknowledgements.acknowledged(),
        2,
        "the commit resolved every carrier it published before it waited for a staging file"
    );
    assert_eq!(acknowledgements.rejected(), 0);
    assert_eq!(
        connector.release_staged_as_done(),
        0,
        "the drop finds no published row staged, so it counts none undelivered"
    );
    drop(connector);
    assert_eq!(
        acknowledgements.acknowledged(),
        2,
        "the emitter's end resolves no published row again"
    );
    assert_eq!(acknowledgements.rejected(), 0);
}

/// A stop deadline can end a commit that the catalog applied while the emitter removes the staging
/// files of what it published, and the emitter keeps running. By then every acknowledgement that
/// commit published is resolved as done, and the emitter's next commit reports the rows it
/// published beside its own.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_commit_ended_while_it_removes_its_staging_files_is_reported_by_the_next_commit() {
    let catalog = StdArc::new(ScriptedCatalog::suspending_after_appends().await);
    let committing: StdArc<dyn Catalog> =
        StdArc::<ScriptedCatalog<SuspendAfterAppend>>::clone(&catalog);
    let mut connector = fixture_emitter(committing, Executor::default()).await;
    let first = StdArc::new(RecordedAcknowledgements::default());
    stage_carriers(&mut connector, &[&[1, 2], &[3]], &first).await;
    end_commit_after_its_append(&mut connector, &catalog).await;
    assert_eq!(
        first.acknowledged(),
        2,
        "the ended commit resolved every carrier it published"
    );

    let second = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[4], &second).await;
    let report = connector
        .commit()
        .await
        .assured("the in-memory catalog accepts the append")
        .assured("the commit publishes the staged row");

    assert_eq!(
        report.messages, 4,
        "the next commit reports the three rows the ended commit published beside its own"
    );
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![1, 2, 3, 4]);
    assert_eq!(
        first.acknowledged(),
        2,
        "no carrier the ended commit published is resolved again"
    );
    assert_eq!(second.acknowledged(), 1);
    assert_eq!(first.rejected(), 0);
    assert_eq!(second.rejected(), 0);
}

/// The test harness's hold on the removal of an applied commit's staging files comes after the
/// commit settled what it published: while the hold keeps the commit waiting, the table holds the
/// rows, each carrier is acknowledged once and the staging file is still there. Once the harness
/// releases it, the commit removes the file and reports the rows.
#[cfg(all(feature = "testing", not(feature = "shuttle")))]
#[nervix_primitives::test]
async fn a_held_staging_file_removal_comes_after_the_commit_acknowledged_its_rows() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let hold = IcebergStagingRemovalHold::default();
    connector.staging_removal_hold = ConfiguredStagingRemovalHold::holding(hold.clone());
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage_carriers(&mut connector, &[&[1, 2], &[3]], &acknowledgements).await;
    let staging_dir = connector.staging_dir.path().to_path_buf();

    let report = {
        let mut commit = std::pin::pin!(connector.commit());
        nervix_primitives::select! {
            _committed = commit.as_mut() => {
                panic!("the commit ended while the harness held its staging file removal")
            }
            () = hold.wait_until_reached() => {}
        }
        assert_eq!(
            committed_user_ids(catalog.as_ref()).await,
            vec![1, 2, 3],
            "the catalog applied the commit before the emitter removes its staging file"
        );
        assert_eq!(
            acknowledgements.acknowledged(),
            2,
            "the held commit resolved every carrier it published"
        );
        assert_eq!(acknowledgements.rejected(), 0);
        let staged_files = std::fs::read_dir(&staging_dir)
            .assured("the fixture's staging directory exists while its emitter does")
            .count();
        assert_eq!(
            staged_files, 1,
            "the held commit has not removed its staging file"
        );
        hold.release();
        commit
            .await
            .assured("the in-memory catalog accepts the append")
            .assured("the commit publishes the staged rows")
    };

    assert_eq!(report.messages, 3);
    assert_eq!(
        acknowledgements.acknowledged(),
        2,
        "no carrier is resolved again once the harness releases the removal"
    );
    assert_eq!(acknowledgements.rejected(), 0);
    assert_eq!(
        staging_files(&connector),
        0,
        "the released commit removed its staging file"
    );
}

/// Only the first removal that reaches the test harness's hold waits there. Once a commit ended at
/// the hold, as a stop deadline ends it while the emitter keeps running, the emitter's next commit
/// removes its own staging file without waiting, though the harness never released the hold, and
/// reports the row the ended commit published beside its own.
#[cfg(all(feature = "testing", not(feature = "shuttle")))]
#[nervix_primitives::test]
async fn only_the_first_staging_file_removal_waits_at_the_harness_hold() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let hold = IcebergStagingRemovalHold::default();
    connector.staging_removal_hold = ConfiguredStagingRemovalHold::holding(hold.clone());
    let first = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[1], &first).await;
    {
        let mut commit = std::pin::pin!(connector.commit());
        nervix_primitives::select! {
            _committed = commit.as_mut() => {
                panic!("the commit ended while the harness held its staging file removal")
            }
            () = hold.wait_until_reached() => {}
        }
    }
    assert_eq!(
        first.acknowledged(),
        1,
        "the commit ended at the hold resolved the carrier it published"
    );

    let second = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[2], &second).await;
    let report = connector
        .commit()
        .await
        .assured("the in-memory catalog accepts the append")
        .assured("the commit publishes the staged row");

    assert_eq!(
        report.messages, 2,
        "the next commit reports the row the ended commit published beside its own"
    );
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![1, 2]);
    assert_eq!(first.acknowledged(), 1);
    assert_eq!(second.acknowledged(), 1);
    assert_eq!(first.rejected(), 0);
    assert_eq!(second.rejected(), 0);
    assert_eq!(
        staging_files(&connector),
        1,
        "the next commit removed its own staging file; the one the ended commit left stays until \
         the staging directory goes with the emitter"
    );
}

/// An emitter drop can interrupt the staging-file cleanup once giving up has begun. The drop
/// still counts every staged row and resolves each retained acknowledgement as done.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn dropping_during_abandonment_acknowledges_and_counts_every_staged_row() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let acknowledgements = StdArc::new(RecordedAcknowledgements::default());
    stage_carriers(&mut connector, &[&[1, 2], &[3]], &acknowledgements).await;
    assert_eq!(staging_files(&connector), 1);

    let mut connector = interrupt_abandonment(connector).await;

    assert_eq!(connector.release_staged_as_done(), 3);
    assert_eq!(connector.release_staged_as_done(), 0);
    drop(connector);
    assert_eq!(acknowledgements.acknowledged(), 2);
    assert_eq!(acknowledgements.rejected(), 0);
    assert!(committed_user_ids(catalog.as_ref()).await.is_empty());
}

/// A file removal may finish after its caller stops waiting. The next give-up can finish cleanup,
/// hand back the original acknowledgements and let the emitter stage and commit a fresh file.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn interrupted_abandonment_resumes_after_a_staging_file_is_removed() {
    let catalog: StdArc<dyn Catalog> = StdArc::new(memory_catalog().await);
    let mut connector = fixture_emitter(StdArc::clone(&catalog), Executor::default()).await;
    let given_up = StdArc::new(RecordedAcknowledgements::default());
    stage_carriers(&mut connector, &[&[1, 2], &[3]], &given_up).await;
    let path = connector
        .staging_files
        .values()
        .next()
        .assured("the staged carriers share a file")
        .path
        .clone();
    let mut connector = interrupt_abandonment(connector).await;
    tokio::fs::remove_file(path)
        .await
        .assured("the file removal finishes after the wait was interrupted");

    assert_eq!(connector.staged_messages(), 3);
    connector
        .abandon_staged()
        .await
        .assured("the resumed cleanup hands the original acknowledgements back")
        .reject("gave up after 0s of retries".to_string());
    assert_eq!(given_up.rejected(), 2);
    assert_eq!(given_up.acknowledged(), 0);
    assert_eq!(connector.staged_messages(), 0);
    assert_eq!(staging_files(&connector), 0);

    let delivered = StdArc::new(RecordedAcknowledgements::default());
    stage(&mut connector, &[4], &delivered).await;
    let report = connector
        .commit()
        .await
        .assured("the emitter can commit after resumed cleanup")
        .assured("the new staged row is committed");
    assert_eq!(report.messages, 1);
    assert_eq!(delivered.acknowledged(), 1);
    assert_eq!(committed_user_ids(catalog.as_ref()).await, vec![4]);
}

#[cfg(not(feature = "shuttle"))]
async fn interrupt_abandonment(mut connector: IcebergTableEmitter) -> IcebergTableEmitter {
    nervix_primitives::task::spawn(async move {
        {
            let mut abandon = std::pin::pin!(connector.abandon_staged());
            std::future::poll_fn(|context| {
                // Spend this poll's cooperative budget to suspend cleanup without depending on
                // how quickly the filesystem answers. 300 polls exceed a native task's budget.
                let exhausted = (0..300).any(|_| {
                    let mut unit = std::pin::pin!(nervix_primitives::task::consume_budget());
                    unit.as_mut().poll(context).is_pending()
                });
                assert!(exhausted);
                assert!(abandon.as_mut().poll(context).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        }
        connector
    })
    .await
    .assured("the emitter is still owned after cleanup was interrupted")
}
