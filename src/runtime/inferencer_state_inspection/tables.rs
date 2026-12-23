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
            OnlyRow, OpenLimits, Opened, PageKey, ReadProgress, RestoredUnit, RowCharge, RowStep,
            StateTableColumns, StateTablePage, StateTableRead, StateTableSource, TableBranches,
            read_page,
        },
    },
    columns::{State, StateCapacity},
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
        // A stopped domain runs neither a unit nor a branch table. That no unit runs is what its
        // reader has to learn.
        let state = CarriedState::of(self, read, processor)?;
        let branches = branches.published(self, read, processor)?;
        match section {
            ProcessorStateSection::Header => {
                let source = CarriedHeaderTable { state };
                read_page(executor, source, branches, read, progress).await
            }
            ProcessorStateSection::State => {
                let source = CarriedRecordTable::of(state)?;
                read_page(executor, source, branches, read, progress).await
            }
            _ => Err(Report::new(ProcessorStatePageError::NoSuchTable)),
        }
    }
}

impl CapturedBranch {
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
    fn of(runtime: &Runtime, read: &StateTableRead<'_>, processor: &NodeRef) -> ReadResult<Self> {
        let unavailable = || Report::new(ProcessorStatePageError::Unavailable);
        let restored = RestoredUnit::of(runtime, read, processor)?;
        let expected = runtime
            .state_placement_for_unit(
                read.domain,
                RuntimeStateKind::Inferencer,
                ModelKind::Inferencer,
                &processor.identifier,
                read.unit,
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
            .domain_routing(read.domain)
            .ok_or_else(unavailable)?
            .load_full();
        let template = routing
            .processor_plans
            .get(&NodeUnitRef::new(processor.clone(), read.unit))
            .and_then(|installed| installed.template.processors.get(&processor.identifier))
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

    /// The state of one branch as its task published it last.
    fn find(&self, key: &PageKey) -> ReadResult<Option<RetainedBranch>> {
        let placement = RuntimeStatePlacement {
            branch_key: key.state_key(),
            ..self.placement.clone()
        };
        let routing = &self.runtime.inner.state_replication_routing;
        let Some(state) = routing.inferencer(&placement) else {
            return Ok(None);
        };
        let generation = state.generations.load();
        if generation.value.is_none() {
            return Ok(None);
        }
        let retained = RetainedBranch::retain(&state, generation, &self.replicas)?;
        Ok(Some(retained))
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
    branch: CapturedBranch,
    incarnation: u64,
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
                .map(|row| row.branch.fingerprint_text_bytes())
                .try_fold(0, usize::checked_add)
                .assured("the fingerprints of a page's rows are short texts");
            let mut fingerprints = StringBuilder::with_capacity(count, text);
            for row in rows {
                match &row.branch.key {
                    Some(key) => fingerprints.append_value(key.fingerprint().to_string()),
                    None => fingerprints.append_null(),
                }
            }
            return Some(StdArc::new(fingerprints.finish()));
        }
        1 => UInt64Array::from_iter_values(rows.map(|row| row.incarnation)),
        2 => UInt64Array::from_iter_values(rows.map(|row| row.branch.revision)),
        3 => UInt64Array::from_iter_values(rows.map(|row| row.branch.persisted)),
        4 => UInt64Array::from_value(bytes, count),
        5 => UInt64Array::from_iter_values(rows.map(|row| row.branch.confirmed)),
        6 => UInt64Array::from_iter_values(rows.map(|row| row.branch.replicas)),
        7 => {
            let text = rows
                .clone()
                .map(|row| row.branch.stage().as_ref().len())
                .try_fold(0, usize::checked_add)
                .assured("the stages of a page's rows are short words");
            let mut stages = StringBuilder::with_capacity(count, text);
            for row in rows {
                stages.append_value(row.branch.stage().as_ref());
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
        let Some(retained) = self.state.find(key)? else {
            return Ok(Opened::Absent);
        };
        let incarnation = retained.value()?.incarnation;
        Ok(Opened::Held(CarriedHeader {
            branch: retained.branch,
            incarnation,
        }))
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
            .branch
            .fingerprint_text_bytes()
            .checked_add(row.branch.stage().as_ref().len())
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
    ) -> ReadResult<StateTableColumns> {
        let bytes = self.state.plan.bytes_per_branch;
        let payload = (0..)
            .map_while(|index| header_column(index, rows.iter(), bytes))
            .collect();
        Ok(StateTableColumns {
            payload,
            ..StateTableColumns::default()
        })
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
    retained_bytes: u64,
}

/// One branch's record. Its publication stays in memory for as long as the page refers to it.
struct CarriedRecord {
    published: RetainedBranch,
    _memory: Reservation,
}

impl CarriedRecordTable {
    fn of(state: CarriedState) -> ReadResult<Self> {
        let record_bytes = StateCapacity::new(&state.plan, 1).body()?;
        let retained_bytes = state
            .plan
            .snapshot_bytes()
            .change_context(ProcessorStatePageError::Admission)?;
        Ok(Self {
            state,
            record_bytes,
            retained_bytes,
        })
    }

    /// The column of the declared field at `index`.
    fn field_column<'a>(
        &self,
        index: usize,
        records: impl ExactSizeIterator<Item = &'a StdArc<CarriedRecord>>,
        cancellation: &Cancellation,
    ) -> ReadResult<ArrayRef> {
        let binding = self
            .state
            .plan
            .bindings
            .get(index)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
        let elements = records
            .len()
            .checked_mul(binding.elements)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        let mut values = Vec::with_capacity(elements);
        for record in records {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            values.extend_from_slice(State::field(record.published.value()?, index, binding)?);
        }
        State::field_column(binding, Float32Array::from(values))
    }
}

impl StateTableSource for CarriedRecordTable {
    type Branch = StdArc<CarriedRecord>;
    type Row = StdArc<CarriedRecord>;
    type Position = OnlyRow;

    async fn open(
        &mut self,
        executor: &Executor,
        key: &PageKey,
        limits: OpenLimits,
    ) -> ReadResult<Opened<Self::Branch>> {
        let Some(published) = self.state.find(key)? else {
            return Ok(Opened::Absent);
        };
        let memory = limits
            .charging
            .reserve(executor, MemoryClass::Bulk, self.retained_bytes)
            .await?;
        Ok(match memory {
            Some(memory) => Opened::Held(StdArc::new(CarriedRecord {
                published,
                _memory: memory,
            })),
            None => Opened::Full,
        })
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
        if first {
            columns = page_memory::add(columns, StateCapacity::objects(&self.state.plan)?)?;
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
        let column = self.field_column(index, rows, &Cancellation::cooperative())?;
        typed_array_from_arrow(column).map_err(map_processor_filter_error)
    }

    fn columns(
        self,
        rows: Vec<Self::Row>,
        cancellation: &Cancellation,
    ) -> ReadResult<StateTableColumns> {
        let fields = self.state.plan.bindings.len();
        let mut payload = Vec::with_capacity(fields);
        for index in 0..fields {
            payload.push(self.field_column(index, rows.iter(), cancellation)?);
        }
        Ok(StateTableColumns {
            payload,
            ..StateTableColumns::default()
        })
    }

    fn confirm(&self) -> ReadResult<()> {
        self.state.restored.confirm()
    }
}
