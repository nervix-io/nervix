//! The state an inferencer carries for its branches as state tables.
//!
//! Layer: data plane.
//! - **Owns.** Finding what a unit published for one key, and the columns that one header row or
//!   one state record of each branch gives a page.
//! - **Depends on.** Installed inference state plans, published generations, how far replicas
//!   confirmed them, and the page driver.
//! - **Must not know.** How a model runs, conditions, or how a page travels.
//!
//! A page looks one branch up at a time and reads what its task published last, so a read asks
//! neither the unit nor the branch.

use arrow_array::{ArrayRef, Float32Array, UInt64Array};
use nervix_models::{CheckpointLineage, NodeRef};
use nervix_vm::TypedArray;

use super::{
    super::{
        processor_state_inspection::memory as page_memory,
        state_table_read::{
            OnlyRow, OpenLimits, Opened, PageColumns, PageKey, ReadProgress, RestoredUnit,
            RowCharge, RowStep, StateTablePage, StateTableRead, StateTableSource, TableBranches,
            read_page,
        },
    },
    *,
};

impl Runtime {
    /// Reads a page of the state the branches of an inferencer unit published.
    pub(in crate::runtime) async fn read_inferencer_table(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
        processor: &NodeRef,
        section: ProcessorStateSection,
        branches: &TableBranches,
        progress: &ReadProgress,
    ) -> ReadResult<StateTablePage> {
        let unit = NodeUnitRef::new(processor.clone(), read.unit);
        // A stopped domain runs neither a unit nor a branch table. That no unit runs is what its
        // reader has to learn.
        let state = CarriedState::of(self, read.domain, &unit)?;
        let branches = branches.published(self, read, processor)?;
        match section {
            ProcessorStateSection::Header => {
                let source = CarriedHeaderTable { state };
                read_page(executor, source, branches, read, progress).await
            }
            ProcessorStateSection::State => {
                let source = CarriedRecordTable::of(state, read)?;
                read_page(executor, source, branches, read, progress).await
            }
            _ => Err(Report::new(ProcessorStatePageError::NoSuchTable)),
        }
    }
}

/// One inferencer unit, and where its branches publish their state.
struct CarriedState {
    runtime: Runtime,
    /// Where the unit publishes without a branch. The place of a branch differs in its key alone.
    placement: RuntimeStatePlacement,
    /// The nodes that keep a copy of the unit's state.
    replicas: BTreeSet<ClusterNodeName>,
    plan: InferencerStatePlan,
    restored: RestoredUnit,
}

impl CarriedState {
    fn of(runtime: &Runtime, domain: &DomainName, unit: &NodeUnitRef) -> ReadResult<Self> {
        let unavailable = || Report::new(ProcessorStatePageError::Unavailable);
        let restored = RestoredUnit::of(runtime, domain, unit)?;
        let processor = &unit.node.identifier;
        let expected = runtime
            .owner_state_placement_for_unit(
                domain,
                RuntimeStateKind::Inferencer,
                ModelKind::Inferencer,
                processor,
                unit.unit,
                None,
            )
            .change_context(ProcessorStatePageError::Unavailable)?;
        let assignment = runtime
            .inner
            .state_replication_routing
            .assignment(&expected)
            .ok_or_else(unavailable)?
            .load_full()
            .ok_or_else(unavailable)?;
        let owners = assignment
            .checkpoint_owners
            .as_ref()
            .ok_or_else(unavailable)?;
        let routing = runtime
            .domain_routing(domain)
            .ok_or_else(unavailable)?
            .load_full();
        let installed = routing.processor_plans.get(unit).ok_or_else(unavailable)?;
        let template = installed
            .template
            .processors
            .get(processor)
            .ok_or_else(unavailable)?;
        let RelayProcessorOperationTemplate::Inferencer {
            state: Some(plan), ..
        } = &template.operation
        else {
            return Err(Report::new(ProcessorStatePageError::Unrestored));
        };
        Ok(Self {
            runtime: runtime.clone(),
            placement: RuntimeStatePlacement {
                checkpoint_lineage: CheckpointLineage::new(0).into(),
                ..expected
            },
            replicas: owners.replicas.clone(),
            plan: plan.clone(),
            restored,
        })
    }

    /// The state of one branch as its task published it last, or nothing when it published none.
    fn find(&self, key: &PageKey) -> Option<CarriedPublication> {
        let placement = RuntimeStatePlacement {
            branch_key: key.state_key(),
            ..self.placement.clone()
        };
        let routing = &self.runtime.inner.state_replication_routing;
        CarriedPublication::newest(routing.inferencer(&placement)?)
    }
}

/// What one branch published last: a state, for only a branch that published one is found.
#[derive(Clone)]
struct CarriedPublication {
    state: Arc<ReplicatedInferencerState>,
    generation: StdArc<Generation<Option<InferencerGeneration>>>,
}

impl CarriedPublication {
    /// What the branch of `state` has published last, or nothing when it published none.
    fn newest(state: Arc<ReplicatedInferencerState>) -> Option<Self> {
        let generation = state.generations.load();
        generation.value.as_ref()?;
        Some(Self { state, generation })
    }

    fn value(&self) -> &InferencerGeneration {
        self.generation
            .value
            .as_ref()
            .assured("a branch that published no state is not found")
    }

    /// What the header table says about the branch of `key`, whose state `replicas` keep too.
    fn header(&self, key: &PageKey, replicas: &BTreeSet<ClusterNodeName>) -> CarriedHeader {
        let revision = self.generation.revision;
        let confirmed = self
            .state
            .replication()
            .with_progress(|progress| progress.holding(replicas, revision));
        CarriedHeader {
            key: key.state_key(),
            incarnation: self.value().incarnation,
            revision,
            persisted: self.state.generations.last_persisted_lsm().min(revision),
            confirmed: u64::try_from(confirmed).assured("a resident replica count fits u64"),
            replicas: u64::try_from(replicas.len()).assured("a resident replica set fits u64"),
        }
    }
}

/// One row about each branch: the lifetime its state belongs to, how far the state has come, and
/// how many nodes keep a copy.
struct CarriedHeaderTable {
    state: CarriedState,
}

/// What the header table says about one branch.
#[derive(Clone)]
struct CarriedHeader {
    key: Option<BranchKey>,
    incarnation: u64,
    revision: u64,
    /// The newest revision this node has stored.
    persisted: u64,
    /// How many replicas hold the revision.
    confirmed: u64,
    /// How many nodes keep a copy of the unit's state.
    replicas: u64,
}

/// How far the state a branch published last has come.
#[derive(Clone, Copy, strum::AsRefStr)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
enum PersistenceStage {
    Published,
    Persisted,
    ReplicaConfirmed,
}

impl CarriedHeader {
    fn stage(&self) -> PersistenceStage {
        if self.persisted < self.revision {
            PersistenceStage::Published
        } else if self.replicas != 0 && self.confirmed == self.replicas {
            PersistenceStage::ReplicaConfirmed
        } else {
            PersistenceStage::Persisted
        }
    }

    /// How long the text of the branch's fingerprint is. Unparametrized state has none.
    fn fingerprint_text_bytes(&self) -> usize {
        match &self.key {
            Some(key) => key
                .fingerprint()
                .fingerprint()
                .len()
                .checked_mul(2)
                .assured("a fingerprint is a few bytes, each written as two digits"),
            None => 0,
        }
    }
}

/// How many of the header table's columns are counters. The other two are texts.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the header table declares the incarnation, the revision, the persisted \
                  revision, the bytes, the confirmed copies and the replicas"
    )
)]
const HEADER_COUNTERS: u64 = 6;

/// The header table's column at `index`, in the order the table declares its columns. Each branch
/// keeps `bytes` of state.
fn header_column<'a>(
    index: usize,
    rows: impl ExactSizeIterator<Item = &'a CarriedHeader> + Clone,
    bytes: u64,
) -> Option<ArrayRef> {
    let count = rows.len();
    let counters = match index {
        0 => {
            let text = rows
                .clone()
                .map(|row| row.fingerprint_text_bytes())
                .try_fold(0, usize::checked_add)
                .assured("the fingerprints of a page's rows are short texts");
            let mut fingerprints = StringBuilder::with_capacity(count, text);
            for row in rows {
                match &row.key {
                    Some(key) => fingerprints.append_value(key.fingerprint().to_string()),
                    None => fingerprints.append_null(),
                }
            }
            return Some(StdArc::new(fingerprints.finish()));
        }
        1 => UInt64Array::from_iter_values(rows.map(|row| row.incarnation)),
        2 => UInt64Array::from_iter_values(rows.map(|row| row.revision)),
        3 => UInt64Array::from_iter_values(rows.map(|row| row.persisted)),
        4 => UInt64Array::from_value(bytes, count),
        5 => UInt64Array::from_iter_values(rows.map(|row| row.confirmed)),
        6 => UInt64Array::from_iter_values(rows.map(|row| row.replicas)),
        7 => {
            let text = rows
                .clone()
                .map(|row| row.stage().as_ref().len())
                .try_fold(0, usize::checked_add)
                .assured("the stages of a page's rows are short words");
            let mut stages = StringBuilder::with_capacity(count, text);
            for row in rows {
                stages.append_value(row.stage().as_ref());
            }
            return Some(StdArc::new(stages.finish()));
        }
        _ => return None,
    };
    Some(StdArc::new(counters))
}

impl StateTableSource for CarriedHeaderTable {
    type Branch = CarriedHeader;
    type Row = CarriedHeader;
    type Position = OnlyRow;

    const OPENS_FREELY: bool = true;

    async fn open(
        &mut self,
        _executor: &Executor,
        key: &PageKey,
        _limits: OpenLimits,
    ) -> ReadResult<Opened<CarriedHeader>> {
        Ok(match self.state.find(key) {
            Some(published) => Opened::Held(published.header(key, &self.state.replicas)),
            None => Opened::Absent,
        })
    }

    fn rows<'a>(
        &'a self,
        header: &'a CarriedHeader,
        _after: Option<OnlyRow>,
    ) -> impl Iterator<Item = ReadResult<RowStep<OnlyRow, CarriedHeader>>> + Send + 'a {
        std::iter::once(Ok(RowStep::Row {
            position: OnlyRow,
            row: header.clone(),
        }))
    }

    fn bytes(&self, row: &CarriedHeader) -> ReadResult<u64> {
        let text = row
            .fingerprint_text_bytes()
            .checked_add(row.stage().as_ref().len())
            .assured("a fingerprint and a stage are short texts");
        let texts = page_memory::add(
            page_memory::slots::<u8>(text)?,
            page_memory::offset_slots(2, false)?,
        )?;
        let counters = page_memory::slots::<u64>(1)?
            .checked_mul(HEADER_COUNTERS)
            .assured("a row has a few counters");
        page_memory::add(texts, counters)
    }

    fn charge(&self, _row: &CarriedHeader, bytes: u64, first: bool) -> ReadResult<RowCharge> {
        // Each text column begins with one more offset, and the fingerprint's may hold nulls.
        let begun = page_memory::offset_slots(if first { 2 } else { 0 }, false)?;
        let validity = page_memory::bitmap(1, first)?;
        let values = page_memory::fixed_columns(bytes, HEADER_COUNTERS, first)?;
        Ok(RowCharge {
            columns: page_memory::add(values, page_memory::add(begun, validity)?)?,
            body: page_memory::add(bytes, page_memory::bitmap(1, false)?)?,
        })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a CarriedHeader> + Clone,
    ) -> ReadResult<TypedArray> {
        let column = header_column(index, rows, self.state.plan.bytes_per_branch)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
        typed_array_from_arrow(column).map_err(map_processor_filter_error)
    }

    fn columns(
        self,
        rows: Vec<CarriedHeader>,
        _cancellation: &Cancellation,
    ) -> ReadResult<PageColumns> {
        let bytes = self.state.plan.bytes_per_branch;
        let columns: Vec<_> = (0..)
            .map_while(|index| header_column(index, rows.iter(), bytes))
            .collect();
        Ok(columns.into())
    }

    fn confirm(&self) -> ReadResult<()> {
        self.state.restored.confirm()
    }
}

/// The state record of each branch, one column for each field the inferencer declares.
struct CarriedRecordTable {
    state: CarriedState,
    /// What the values of one record take.
    record_bytes: u64,
    /// What keeping one publication in memory takes.
    publication_bytes: u64,
    /// Whether the read asks its condition about the records.
    judged: bool,
    /// Keeps the publication in memory whose record a page without judged records copies, one after
    /// another. The first branch of the page charges it for all.
    borrowed: Option<Reservation>,
}

/// One branch's record.
#[derive(Clone)]
enum CarriedRecord {
    /// The record a condition is asked about, which is the one the page then returns.
    Judged(StdArc<JudgedRecord>),
    /// Whichever record the branch has published last when the page copies it. Only the page's
    /// `borrowed` memory keeps it then, so the page takes no more for a record than its columns do.
    /// A branch that has ended by then has no record any more, and the page leaves it out.
    Newest(Arc<ReplicatedInferencerState>),
}

/// A record whose publication stays in memory for as long as the page refers to it.
struct JudgedRecord {
    published: CarriedPublication,
    _memory: Reservation,
}

impl CarriedRecord {
    /// The publication to copy the record from, unless the record is gone.
    fn publication(&self) -> Option<CarriedPublication> {
        match self {
            Self::Judged(record) => Some(record.published.clone()),
            Self::Newest(state) => CarriedPublication::newest(state.clone()),
        }
    }
}

impl CarriedRecordTable {
    fn of(state: CarriedState, read: &StateTableRead<'_>) -> ReadResult<Self> {
        let record_bytes = columns::record_bytes(&state.plan)?;
        let publication_bytes = state
            .plan
            .snapshot_bytes()
            .change_context(ProcessorStatePageError::Admission)?;
        Ok(Self {
            state,
            record_bytes,
            publication_bytes,
            judged: read.judges_rows::<Self>(),
            borrowed: None,
        })
    }
}

impl StateTableSource for CarriedRecordTable {
    type Branch = CarriedRecord;
    type Row = CarriedRecord;
    type Position = OnlyRow;

    async fn open(
        &mut self,
        executor: &Executor,
        key: &PageKey,
        limits: OpenLimits,
    ) -> ReadResult<Opened<Self::Branch>> {
        let Some(published) = self.state.find(key) else {
            return Ok(Opened::Absent);
        };
        if self.borrowed.is_some() {
            return Ok(Opened::Held(CarriedRecord::Newest(published.state)));
        }
        let memory = limits
            .charging
            .reserve(executor, MemoryClass::Bulk, self.publication_bytes)
            .await?;
        let Some(memory) = memory else {
            return Ok(Opened::Full);
        };
        if self.judged {
            let judged = JudgedRecord {
                published,
                _memory: memory,
            };
            return Ok(Opened::Held(CarriedRecord::Judged(StdArc::new(judged))));
        }
        self.borrowed = Some(memory);
        Ok(Opened::Held(CarriedRecord::Newest(published.state)))
    }

    fn rows<'a>(
        &'a self,
        record: &'a Self::Branch,
        _after: Option<OnlyRow>,
    ) -> impl Iterator<Item = ReadResult<RowStep<OnlyRow, Self::Row>>> + Send + 'a {
        std::iter::once(Ok(RowStep::Row {
            position: OnlyRow,
            row: record.clone(),
        }))
    }

    fn bytes(&self, _row: &Self::Row) -> ReadResult<u64> {
        Ok(self.record_bytes)
    }

    fn charge(&self, _row: &Self::Row, bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let fields = u64::try_from(self.state.plan.bindings.len())
            .assured("the fields of one declaration fit u64");
        let mut columns = page_memory::fixed_columns(bytes, fields, first)?;
        // Whether the record is still there when the page copies it.
        columns = page_memory::add(columns, page_memory::slots::<bool>(1)?)?;
        if first {
            columns = page_memory::add(columns, columns::object_bytes(&self.state.plan)?)?;
        }
        Ok(RowCharge {
            columns,
            body: bytes,
        })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a Self::Row> + Clone,
    ) -> ReadResult<TypedArray> {
        let binding = self
            .state
            .plan
            .bindings
            .get(index)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
        let mut values = columns::field_values(binding, rows.len())?;
        for record in rows {
            let published = record
                .publication()
                .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
            values.extend_from_slice(columns::field(published.value(), index, binding)?);
        }
        let column = columns::field_column(binding, Float32Array::from(values))?;
        typed_array_from_arrow(column).map_err(map_processor_filter_error)
    }

    fn columns(self, rows: Vec<Self::Row>, cancellation: &Cancellation) -> ReadResult<PageColumns> {
        let bindings = &self.state.plan.bindings;
        let mut fields = Vec::with_capacity(bindings.len());
        for binding in bindings {
            fields.push(columns::field_values(binding, rows.len())?);
        }
        let mut held = Vec::with_capacity(rows.len());
        // Record after record, so that each publication is read once and as a whole, and is given
        // back before the next one.
        for record in rows {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let published = record.publication();
            held.push(published.is_some());
            let Some(published) = published else {
                continue;
            };
            for (index, (binding, values)) in bindings.iter().zip(&mut fields).enumerate() {
                values.extend_from_slice(columns::field(published.value(), index, binding)?);
            }
        }
        let mut columns = Vec::with_capacity(bindings.len());
        for (binding, values) in bindings.iter().zip(fields) {
            columns.push(columns::field_column(binding, Float32Array::from(values))?);
        }
        Ok(PageColumns {
            columns,
            held: Some(held),
        })
    }

    fn confirm(&self) -> ReadResult<()> {
        self.state.restored.confirm()
    }
}
