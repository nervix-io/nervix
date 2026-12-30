//! What a reader sees of the state an inferencer carries for its branches.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** That a record keeps every bit of every field it declares, what a header says about
//!   its branch, what a read that goes on while the branches run their models returns, what a page
//!   makes of a record that is gone before it is copied, and what the pages take.
//! - **Depends on.** States published on one test node, and the production page reader over them.
//! - **Must not know.** How a model runs, sessions, other nodes, or how a coordinator joins the
//!   pages of several units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    borrow::Cow,
    num::{NonZeroU32, NonZeroUsize},
    pin::pin,
};

use arrow_array::{
    Array as _, ArrayRef, RecordBatch,
    cast::AsArray as _,
    types::{Float32Type, UInt64Type},
};
use nervix_arbitrary::Entropy;
use nervix_execution::CpuSemaphore;
use nervix_models::{
    CheckpointLineage, CheckpointRevision, DomainNodeRef, InferencerExecutionMode,
    InferencerModelFingerprint, InferencerStateInitial, InferencerTensorElementType,
    InferencerTensorRepresentation, InferencerTensorSchema, InferencerWorkingMemory, SchemaField,
    SchemaFingerprint, StateTableReach, StateTableRowPositions,
};
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    inferencer_state_snapshot::TensorSnapshot,
    runtime::{
        CheckpointOwners, CompiledInferencerInputProgram, FilledCpuPlace,
        RelayProcessorOutputsTemplate, ScheduledStateAssignment, ScheduledStateIdentity,
        UnitRestore,
        inferencer::NativeGeneration,
        named,
        processor_state_inspection::memory as page_memory,
        state_table_read::{
            StateTablePage,
            fixtures::{
                PATIENCE, TableNode, hold_all_but, layout, read_to_end, row_tenants, tenant,
                until_it_waits_for_the_permit,
            },
        },
        test_schema,
    },
};

/// The branch lifetime the test records belong to.
const INCARNATION: u64 = 17;

/// The history in which the test unit publishes its checkpoints.
const LINEAGE: CheckpointLineage = CheckpointLineage::new(0);

/// One field a record declares.
struct Declared {
    name: &'static str,
    /// How long the field's list is, and each list within it. A single number has none.
    axes: Vec<u32>,
}

fn declared(name: &'static str, axes: &[u32]) -> Declared {
    Declared {
        name,
        axes: axes.to_vec(),
    }
}

/// The state plan of an inferencer that declares `fields`.
fn plan(fields: impl IntoIterator<Item = Declared>) -> InferencerStatePlan {
    let mut bindings = Vec::new();
    let mut elements = 0_usize;
    for field in fields {
        let mut dimensions = Vec::new();
        for axis in field.axes {
            dimensions.push(InferencerTensorDimension::Fixed(
                NonZeroU32::new(axis).assured("the tests declare no empty list"),
            ));
        }
        let schema = InferencerTensorSchema {
            representation: InferencerTensorRepresentation::Dense,
            element_type: InferencerTensorElementType::F32,
            dimensions,
        };
        let numbers = schema
            .fixed_element_count()
            .assured("the tests declare small fields");
        elements = elements
            .checked_add(numbers)
            .assured("the tests declare a few small fields");
        bindings.push(InferencerStatePortPlan {
            field: named(field.name),
            sensitive: false,
            input: format!("{}_in", field.name),
            output: format!("{}_out", field.name),
            elements: numbers,
            schema,
            initial: InferencerStateInitial::Zeros,
        });
    }
    let bytes = elements
        .checked_mul(size_of::<f32>())
        .assured("the tests declare a few small fields");
    InferencerStatePlan {
        bindings,
        bytes_per_branch: u64::try_from(bytes).assured("a small record's length fits u64"),
    }
}

/// An inferencer that carries state, as one test runtime runs it. Two other nodes keep a copy.
struct Carrier {
    node: TableNode,
    plan: InferencerStatePlan,
}

/// The nodes that keep a copy of the state.
fn replicas() -> [ClusterNodeName; 2] {
    ["node-2", "node-3"].map(|name| ClusterNodeName::parse(name).assured("a valid node name"))
}

impl Carrier {
    /// Runs an inferencer by `plan` with a branch for each of `tenants`.
    fn of_tenants<'a>(
        plan: InferencerStatePlan,
        tenants: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        let kind = ModelKind::Inferencer;
        let node = TableNode::of_tenants(Runtime::default(), kind, "scores", tenants);
        let owner = ClusterNodeName::parse("node-1").assured("a valid node name");
        node.runtime.publish_state_assignment(
            DomainNodeRef::node_in(node.domain.clone(), kind, node.node.identifier.clone()),
            ScheduledStateAssignment {
                checkpoint_lineage: LINEAGE,
                identity: ScheduledStateIdentity {
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: Some(InferencerModelFingerprint::from_digest([5; 32])),
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(owner.clone()),
                    executors: BTreeSet::from([owner]),
                    replicas: BTreeSet::from(replicas()),
                }),
            },
        );
        // A read takes the plan of the state alone. The model it belongs to is any.
        let inputs = CompiledInferencerInputProgram::compile(
            &node.node.identifier,
            &[],
            &test_schema(&[]),
            None,
            nervix_vm::VmSettings::default(),
        )
        .assured("a model without message inputs maps nothing");
        node.run(RelayProcessorOperationTemplate::Inferencer {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            resource: named("models"),
            resource_version: 1,
            file: "scores.onnx".to_owned(),
            inputs: Vec::new(),
            output_schema: Vec::new(),
            mode: InferencerExecutionMode::PerMessage,
            working_memory: InferencerWorkingMemory::Released,
            state: Some(plan.clone()),
            compiled_input_program: Box::new(inputs),
            prepared: None,
        });
        Self { node, plan }
    }

    /// The columns of the table of `section`, as a reader's coordinator declares them.
    fn columns(&self, section: ProcessorStateSection) -> Vec<SchemaField> {
        let mut fields = Vec::new();
        for binding in &self.plan.bindings {
            fields.push(SchemaField {
                name: binding.field.clone(),
                ty: binding.schema.message_type(),
                optional: false,
                sensitive: binding.sensitive,
            });
        }
        section.inferencer_fields(&fields, false)
    }

    /// Where the branch of `name` publishes its state.
    async fn state(&self, name: &str) -> Arc<ReplicatedInferencerState> {
        let placement = self
            .node
            .placement(RuntimeStateKind::Inferencer, Some(tenant(name)));
        let runtime = &self.node.runtime;
        runtime
            .replicated_inferencer_state(placement, &self.plan, runtime.inspection_executor())
            .await
            .assured("a runtime without a store starts the branch without a state")
    }

    /// Publishes `record`, the numbers of each field, as what the branch of `name` carries.
    async fn carry(&self, name: &str, record: &[Vec<f32>]) -> Arc<ReplicatedInferencerState> {
        let mut tensors = Vec::new();
        for (binding, numbers) in self.plan.bindings.iter().zip(record) {
            let mut shape = Vec::new();
            for dimension in &binding.schema.dimensions {
                let InferencerTensorDimension::Fixed(size) = dimension else {
                    panic!("a state field has fixed axes");
                };
                shape.push(u64::from(size.get()));
            }
            tensors.push(TensorSnapshot {
                shape,
                values: Cow::Owned(numbers.clone()),
            });
        }
        let generation =
            NativeGeneration::restore(tensors, &self.plan, &Cancellation::cooperative())
                .assured("the record has the declared fields");
        let snapshot_bytes = self
            .plan
            .snapshot_bytes()
            .assured("a small record has a small snapshot");
        let state = self.state(name).await;
        state.publish(Some(InferencerGeneration::new(
            INCARNATION,
            Arc::new(generation),
            snapshot_bytes,
        )));
        state
    }

    /// Every page of the records, each with at most `rows` of them.
    async fn record_pages(&self, rows: usize) -> Vec<StateTablePage> {
        let section = ProcessorStateSection::State;
        self.node
            .section_pages(section, &self.columns(section), rows)
            .await
    }

    /// What the header table says about the one branch that has a state.
    async fn header(&self) -> ListedHeader {
        let section = ProcessorStateSection::Header;
        let pages = self
            .node
            .section_pages(section, &self.columns(section), usize::MAX)
            .await;
        let [page] = pages.as_slice() else {
            panic!("one row takes one page");
        };
        let [batch] = page.batches.as_slice() else {
            panic!("a page its owner keeps stands in one batch");
        };
        assert_eq!(batch.num_rows(), 1, "one branch has a state");
        assert_eq!(page.positions, StateTableRowPositions::OnePerBranch);
        let text = |column: usize| batch.column(column).as_string::<i32>().value(0).to_owned();
        let number = |column: usize| batch.column(column).as_primitive::<UInt64Type>().value(0);
        ListedHeader {
            fingerprint: text(0),
            incarnation: number(1),
            revision: number(2),
            persisted: number(3),
            bytes: number(4),
            confirmed: number(5),
            replicas: number(6),
            stage: text(7),
        }
    }
}

/// One row of the header table.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListedHeader {
    fingerprint: String,
    incarnation: u64,
    revision: u64,
    persisted: u64,
    bytes: u64,
    confirmed: u64,
    replicas: u64,
    stage: String,
}

/// One record as a page lists it, each field by the bits of its numbers. The last axis runs
/// fastest.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListedRecord {
    tenant: String,
    fields: Vec<Vec<u32>>,
}

fn listed(tenant: &str, record: &[Vec<f32>]) -> ListedRecord {
    let mut fields = Vec::new();
    for numbers in record {
        fields.push(numbers.iter().map(|number| number.to_bits()).collect());
    }
    ListedRecord {
        tenant: tenant.to_owned(),
        fields,
    }
}

fn listed_records(page: &StateTablePage) -> Vec<ListedRecord> {
    let mut records = Vec::new();
    let Some(batch) = page.batches.first() else {
        return records;
    };
    for (row, tenant) in row_tenants(page).into_iter().enumerate() {
        let mut fields = Vec::new();
        for column in batch.columns() {
            assert_eq!(column.null_count(), 0, "a branch carries every field");
            fields.push(number_bits(&column.slice(row, 1)));
        }
        records.push(ListedRecord { tenant, fields });
    }
    assert_eq!(records.len(), batch.num_rows(), "each row stands in a run");
    assert_eq!(page.positions, StateTableRowPositions::OnePerBranch);
    records
}

/// The bits of the numbers under every list of `column`.
fn number_bits(column: &ArrayRef) -> Vec<u32> {
    if let Some(lists) = column.as_fixed_size_list_opt() {
        return number_bits(lists.values());
    }
    let numbers = column.as_primitive::<Float32Type>();
    numbers
        .values()
        .iter()
        .map(|number| number.to_bits())
        .collect()
}

fn all_records(pages: &[StateTablePage]) -> Vec<ListedRecord> {
    pages.iter().flat_map(listed_records).collect()
}

/// A record comes back bit for bit, with the sign of a zero and the payload of what is no number,
/// and the records stand in the order of their branches' keys however few of them a page takes.
#[nervix_primitives::test]
async fn records_keep_every_bit_of_every_field_in_the_order_of_their_keys() {
    let fields = [
        declared("count", &[]),
        declared("hidden", &[2, 3]),
        declared("total", &[2]),
    ];
    let carrier = Carrier::of_tenants(plan(fields), ["acme", "beta", "gamma"]);
    let acme = [
        vec![-0.0],
        vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
        vec![f32::from_bits(0x7fc1_2345), f32::INFINITY],
    ];
    let beta = [
        vec![f32::MIN_POSITIVE],
        vec![0.5; 6],
        vec![f32::NEG_INFINITY, 7.0],
    ];
    // The branches publish in another order than that of their keys.
    carrier.carry("beta", &beta).await;
    carrier.carry("acme", &acme).await;
    for rows in 1..=3 {
        let records = all_records(&carrier.record_pages(rows).await);
        assert_eq!(records, [listed("acme", &acme), listed("beta", &beta)]);
    }
}

/// A read goes on behind the branch it listed last, although the branches ran their models since.
/// It shows each branch as it is when its turn comes.
#[nervix_primitives::test]
async fn a_read_goes_on_while_the_branches_run_their_models() {
    let tenants = ["acme", "beta", "delta", "gamma"];
    let carrier = Carrier::of_tenants(plan([declared("total", &[])]), tenants);
    for (name, total) in [("acme", 1.0), ("beta", 2.0), ("delta", 3.0)] {
        carrier.carry(name, &[vec![total]]).await;
    }
    let table = carrier.node.section(ProcessorStateSection::State);
    let columns = carrier.columns(ProcessorStateSection::State);
    let mut read = carrier.node.read(&table, &layout(&columns));
    read.bounds.rows = NonZeroUsize::MIN;
    let page = carrier.node.next_page(&mut read).await;
    assert_eq!(listed_records(&page), [listed("acme", &[vec![1.0]])]);

    for (name, total) in [("acme", 4.0), ("beta", 5.0), ("gamma", 6.0)] {
        carrier.carry(name, &[vec![total]]).await;
    }
    assert!(
        carrier.state("delta").await.withdraw_tensors(),
        "the branch had a state to give up"
    );
    read.bounds.rows = NonZeroUsize::MAX;
    let executor = carrier.node.runtime.inspection_executor();
    let rest = carrier.node.page(executor, &read).await;
    assert_eq!(rest.reached, StateTableReach::End);
    assert_eq!(
        listed_records(&rest),
        [listed("beta", &[vec![5.0]]), listed("gamma", &[vec![6.0]])]
    );
}

/// A header tells whether the state a branch published last is stored on its node, and whether
/// every node that keeps a copy has it.
#[nervix_primitives::test]
async fn a_header_tells_how_far_the_state_of_its_branch_has_come() {
    let fields = plan([declared("total", &[2])]);
    let carrier = Carrier::of_tenants(fields, ["acme", "beta"]);
    let state = carrier.carry("acme", &[vec![1.0, 2.0]]).await;
    let revision = state.generations.load().revision;
    let published = ListedHeader {
        fingerprint: tenant("acme").fingerprint().to_string(),
        incarnation: INCARNATION,
        revision,
        persisted: 0,
        bytes: 8,
        confirmed: 0,
        replicas: 2,
        stage: "PUBLISHED".to_owned(),
    };
    assert_eq!(carrier.header().await, published);

    state.generations.record_persisted(revision);
    let persisted = ListedHeader {
        persisted: revision,
        stage: "PERSISTED".to_owned(),
        ..published
    };
    assert_eq!(carrier.header().await, persisted);

    let [first, second] = replicas();
    let confirmed = CheckpointRevision::new(LINEAGE, revision);
    state.replication().record_in_line(&first, confirmed);
    let once = ListedHeader {
        confirmed: 1,
        ..persisted.clone()
    };
    assert_eq!(carrier.header().await, once);
    state.replication().record_in_line(&second, confirmed);
    let twice = ListedHeader {
        confirmed: 2,
        stage: "REPLICA_CONFIRMED".to_owned(),
        ..persisted.clone()
    };
    assert_eq!(carrier.header().await, twice);

    // The branch ran its model once more, and nobody has that state yet.
    carrier.carry("acme", &[vec![3.0, 4.0]]).await;
    let next = ListedHeader {
        revision: revision
            .checked_add(1)
            .assured("a test publishes a few times"),
        stage: "PUBLISHED".to_owned(),
        ..persisted
    };
    assert_eq!(carrier.header().await, next);
}

/// Records that the bulk memory cannot hold together arrive in several pages, each with at least
/// one record, and every record arrives once and in order.
#[nervix_primitives::test]
async fn records_beyond_the_bulk_memory_arrive_page_after_page() {
    // Each record takes 256 KiB, so all eight take the whole room, and a page also keeps the record
    // it copies in memory.
    const NUMBERS: u32 = 64 * 1024;
    const ROOM: u64 = 2 * 1024 * 1024;
    let tenants = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let carrier = Carrier::of_tenants(plan([declared("hidden", &[NUMBERS])]), tenants);
    let mut expected = Vec::new();
    for (number, name) in (0_u8..).zip(tenants) {
        let numbers = usize::try_from(NUMBERS).assured("a field's length fits the address space");
        let record = [vec![f32::from(number); numbers]];
        carrier.carry(name, &record).await;
        expected.push(listed(name, &record));
    }
    let executor = carrier.node.runtime.inspection_executor();
    let _held = hold_all_but(executor, MemoryClass::Commands, ROOM);
    let table = carrier.node.section(ProcessorStateSection::State);
    let columns = carrier.columns(ProcessorStateSection::State);
    let read = carrier.node.read(&table, &layout(&columns));
    let pages = read_to_end(read, async |read| {
        let mut page = carrier.node.page(executor, read).await;
        // The reader is done with a page before it asks for the next one.
        page.memory = None;
        page
    })
    .await;
    assert!(pages.len() > 1, "no page holds more than there is room for");
    for page in &pages {
        assert!(
            !listed_records(page).is_empty(),
            "every page brings the read further"
        );
    }
    assert!(all_records(&pages) == expected, "every record arrives once");
}

/// A page keeps one record in memory beside its columns, and copies the others into them after it.
/// Only a page whose condition is asked about the records keeps all it returns: they are the ones
/// the condition was asked about, whatever their branches publish meanwhile.
#[nervix_primitives::test]
async fn a_page_keeps_only_the_records_its_condition_is_asked_about() {
    // Six records take 1.5 MiB. The room holds them and one of them again, but not all of them
    // twice.
    const NUMBERS: u32 = 64 * 1024;
    const ROOM: u64 = 2 * 1024 * 1024;
    let tenants = ["a", "b", "c", "d", "e", "f"];
    let fields = [declared("hidden", &[NUMBERS]), declared("total", &[])];
    let carrier = Carrier::of_tenants(plan(fields), tenants);
    let numbers = usize::try_from(NUMBERS).assured("a field's length fits the address space");
    let mut expected = Vec::new();
    for (number, name) in (0_u8..).zip(tenants) {
        let number = f32::from(number);
        let record = [vec![number; numbers], vec![number]];
        carrier.carry(name, &record).await;
        expected.push(listed(name, &record));
    }
    let executor = carrier.node.runtime.inspection_executor();
    let _held = hold_all_but(executor, MemoryClass::Commands, ROOM);
    let table = carrier.node.section(ProcessorStateSection::State);
    let columns = carrier.columns(ProcessorStateSection::State);
    for (condition, in_one_page) in [
        (None, true),
        (Some("branch.tenant >= 'a'"), true),
        (Some("state.total >= 0.0"), false),
    ] {
        let mut read = carrier.node.read(&table, &layout(&columns));
        read.condition = condition.map(|text| carrier.node.condition(text, &columns));
        let pages = read_to_end(read, async |read| {
            let mut page = carrier.node.page(executor, read).await;
            page.memory = None;
            page
        })
        .await;
        assert_eq!(
            pages.len() == 1,
            in_one_page,
            "a read with the condition {condition:?} took {} pages",
            pages.len()
        );
        assert!(all_records(&pages) == expected, "every record arrives once");
    }
}

/// A key that moves to another partition takes its state along, and its former unit gives up the
/// record it published. A page that came to the branch before, but has not copied the record yet,
/// leaves it out and returns the others.
#[nervix_primitives::test]
async fn a_record_that_is_gone_before_its_page_copies_it_is_left_out() {
    let tenants = ["acme", "beta", "gamma"];
    let carrier = Carrier::of_tenants(plan([declared("total", &[])]), tenants);
    let mut left = Vec::new();
    for (name, total) in tenants.into_iter().zip([1.0, 2.0, 3.0]) {
        carrier.carry(name, &[vec![total]]).await;
        left.push(listed(name, &[vec![total]]));
    }
    let executor = carrier.node.runtime.inspection_executor();
    let table = carrier.node.section(ProcessorStateSection::State);
    let columns = carrier.columns(ProcessorStateSection::State);
    let read = carrier.node.read(&table, &layout(&columns));
    for gone in ["beta", "gamma", "acme"] {
        let busy = FilledCpuPlace::fill(executor, CpuSemaphore::Control).await;
        let mut page = pin!(carrier.node.page(executor, &read));
        until_it_waits_for_the_permit(executor, page.as_mut()).await;
        assert!(
            carrier.state(gone).await.withdraw_tensors(),
            "the branch had a state to give up"
        );
        busy.release().await;
        let page = timeout(PATIENCE, page)
            .await
            .assured("the page is put together once the permit is free");
        left.retain(|record| record.tenant != gone);
        assert_eq!(listed_records(&page), left);
        assert_eq!(page.runs.len(), left.len(), "the page names no branch more");
        assert_eq!(page.batches.is_empty(), left.is_empty());
        assert_eq!(page.reached, StateTableReach::End);
    }
}

/// A condition selects the record it was asked about. The page returns that one, although the branch
/// has published another since, or none.
#[nervix_primitives::test]
async fn a_page_returns_the_record_its_condition_was_asked_about() {
    let tenants = ["acme", "beta"];
    let carrier = Carrier::of_tenants(plan([declared("total", &[])]), tenants);
    for name in tenants {
        carrier.carry(name, &[vec![1.0]]).await;
    }
    let executor = carrier.node.runtime.inspection_executor();
    let table = carrier.node.section(ProcessorStateSection::State);
    let columns = carrier.columns(ProcessorStateSection::State);
    let mut read = carrier.node.read(&table, &layout(&columns));
    read.condition = Some(carrier.node.condition("state.total = 1.0", &columns));
    let busy = FilledCpuPlace::fill(executor, CpuSemaphore::Control).await;
    let mut page = pin!(carrier.node.page(executor, &read));
    until_it_waits_for_the_permit(executor, page.as_mut()).await;
    carrier.carry("acme", &[vec![2.0]]).await;
    assert!(
        carrier.state("beta").await.withdraw_tensors(),
        "the branch had a state to give up"
    );
    busy.release().await;
    let page = timeout(PATIENCE, page)
        .await
        .assured("the page is put together once the permit is free");
    let asked = tenants.map(|name| listed(name, &[vec![1.0]]));
    assert_eq!(listed_records(&page), asked);
}

/// The two tables of a carrier.
const TABLES: [ProcessorStateSection; 2] =
    [ProcessorStateSection::Header, ProcessorStateSection::State];

/// A carrier whose three branches each keep a list of `lists` lists of 64 numbers and one number.
async fn carrier_of_lists(lists: u32) -> Carrier {
    let tenants = ["acme", "beta", "gamma"];
    let fields = [declared("hidden", &[lists, 64]), declared("total", &[])];
    let carrier = Carrier::of_tenants(plan(fields), tenants);
    let numbers = usize::try_from(lists).assured("a field's length fits the address space") * 64;
    for name in tenants {
        carrier.carry(name, &[vec![0.5; numbers], vec![1.0]]).await;
    }
    carrier
}

/// A page is charged what its columns allocate and little more, so it neither holds memory nobody
/// counted nor ends early for memory it does not need.
#[nervix_primitives::test]
async fn a_page_is_charged_what_its_records_allocate() {
    let carrier = carrier_of_lists(256).await;
    for section in TABLES {
        let table = carrier.node.section(section);
        let read = carrier
            .node
            .read(&table, &layout(&carrier.columns(section)));
        let (page, charged) = carrier.node.charged_page(&read).await;
        let [batch] = page.batches.as_slice() else {
            panic!("a page its owner keeps stands in one batch");
        };
        assert_eq!(batch.num_rows(), 3);
        page_memory::assert_buffers(batch.columns().iter(), charged);
        if section == ProcessorStateSection::State {
            let records = 3 * carrier.plan.bytes_per_branch;
            assert!(
                charged < records + records / 10,
                "a page of {records} bytes of numbers is charged {charged}"
            );
        }
    }
}

/// A page for another node encodes its reply from what it set aside while it took its rows, so it
/// never waits for memory it holds itself.
#[nervix_primitives::test]
async fn a_page_for_another_node_is_encoded_from_what_it_set_aside() {
    for lists in [1, 256] {
        let carrier = carrier_of_lists(lists).await;
        for section in TABLES {
            let table = carrier.node.section(section);
            let read = carrier
                .node
                .read(&table, &layout(&carrier.columns(section)));
            assert_eq!(carrier.node.rows_sent_alone(read).await, 3);
        }
    }
}

/// A condition reads the numbers of a record, single ones and lists, and what the header says.
#[nervix_primitives::test]
async fn a_condition_reads_the_columns_of_both_tables() {
    let fields = [declared("hidden", &[2]), declared("total", &[])];
    let carrier = Carrier::of_tenants(plan(fields), ["acme", "beta", "gamma"]);
    let acme = carrier.carry("acme", &[vec![1.0, 2.0], vec![3.0]]).await;
    carrier.carry("beta", &[vec![10.0, 20.0], vec![3.0]]).await;
    carrier.carry("gamma", &[vec![20.0, 1.0], vec![4.0]]).await;
    let revision = acme.generations.load().revision;
    acme.generations.record_persisted(revision);

    for (section, condition, tenants) in [
        (
            ProcessorStateSection::State,
            "max(state.hidden) = 20.0",
            vec!["beta", "gamma"],
        ),
        (
            ProcessorStateSection::State,
            "max(state.hidden) < 20.5 AND state.total = 3.0",
            vec!["acme", "beta"],
        ),
        (
            ProcessorStateSection::Header,
            "state.stage = 'PERSISTED'",
            vec!["acme"],
        ),
        (
            ProcessorStateSection::Header,
            "state.persisted_revision < state.publication_revision AND state.state_bytes = 12",
            vec!["beta", "gamma"],
        ),
    ] {
        let columns = carrier.columns(section);
        let table = carrier.node.section(section);
        let mut read = carrier.node.read(&table, &layout(&columns));
        read.condition = Some(carrier.node.condition(condition, &columns));
        let executor = carrier.node.runtime.inspection_executor();
        let mut selected = Vec::new();
        for page in carrier.node.pages(executor, read).await {
            let rows = page
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>();
            let listed = row_tenants(&page);
            assert_eq!(listed.len(), rows);
            selected.extend(listed);
        }
        assert_eq!(selected, tenants, "{condition}");
    }
}

/// A unit that still restores its branches does not know all it carries yet. It refuses a page
/// then, instead of leaving out what it has not come to.
#[nervix_primitives::test]
async fn a_unit_still_restoring_its_branches_refuses_a_page() {
    let carrier = carrier_of_lists(1).await;
    carrier.node.restore.send_replace(UnitRestore::Pending);
    for section in TABLES {
        let columns = carrier.columns(section);
        let refused = carrier.node.section_refusal(section, &columns).await;
        assert!(
            matches!(
                refused.current_context(),
                ProcessorStatePageError::Unrestored
            ),
            "the table of {section:?} is refused, found {refused:?}"
        );
    }
    carrier.node.restore.send_replace(UnitRestore::Finished);
    assert_eq!(all_records(&carrier.record_pages(3).await).len(), 3);
}

#[nervix_primitives::test]
async fn a_table_an_inferencer_does_not_keep_is_refused() {
    let carrier = carrier_of_lists(1).await;
    for section in [ProcessorStateSection::Rows, ProcessorStateSection::Keys] {
        let refused = carrier.node.section_refusal(section, &[]).await;
        assert!(
            matches!(
                refused.current_context(),
                ProcessorStatePageError::NoSuchTable
            ),
            "the table of {section:?} is refused, found {refused:?}"
        );
    }
}

/// The names of the fields a generated plan declares, and of the branches that carry them.
const FIELDS: [&str; 3] = ["field_0", "field_1", "field_2"];
const TENANTS: [&str; 2] = ["tenant_0", "tenant_1"];

/// Generated state plans of one to three fields, each a single number or a fixed-size list of rank
/// one or two with axes of one to three numbers, and one or two branches whose records hold
/// generated bits: a page returns one row for each branch in the order of their keys, with every
/// field as its declared Arrow type and every bit in place.
#[test]
fn bolero_state_sections_keep_every_field_type_and_float_bit() {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the property runtime opens");
    bolero::check!()
        .with_iterations(64)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let mut entropy = Entropy::new(bytes);
            let fields = 1 + usize::from(entropy.byte() % 3);
            let mut declarations = Vec::with_capacity(fields);
            for name in &FIELDS[..fields] {
                let rank = entropy.byte() % 3;
                let mut axes = Vec::new();
                for _ in 0..rank {
                    axes.push(1 + u32::from(entropy.byte() % 3));
                }
                declarations.push(declared(name, &axes));
            }
            let plan = plan(declarations);
            let branches = 1 + usize::from(entropy.byte() % 2);
            let tenants = &TENANTS[..branches];
            let mut records = Vec::with_capacity(branches);
            for _ in tenants {
                let mut record = Vec::with_capacity(fields);
                for binding in &plan.bindings {
                    let mut numbers = Vec::with_capacity(binding.elements);
                    for _ in 0..binding.elements {
                        let bits = std::array::from_fn(|_| entropy.byte());
                        numbers.push(f32::from_bits(u32::from_le_bytes(bits)));
                    }
                    record.push(numbers);
                }
                records.push(record);
            }
            runtime.block_on(async {
                let carrier = Carrier::of_tenants(plan, tenants.iter().copied());
                let mut expected = Vec::with_capacity(branches);
                for (tenant, record) in tenants.iter().zip(&records) {
                    carrier.carry(tenant, record).await;
                    expected.push(listed(tenant, record));
                }
                let pages = carrier.record_pages(branches).await;
                assert_eq!(pages.len(), 1, "every record fits the first page");
                assert_eq!(all_records(&pages), expected);
                let batch = &pages[0].batches[0];
                for (binding, column) in carrier.plan.bindings.iter().zip(batch.columns()) {
                    let ty = binding.schema.message_type();
                    assert_eq!(column.data_type(), &ty.arrow_data_type());
                }
            });
        });
}
