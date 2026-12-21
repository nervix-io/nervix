//! Layer: data plane.
//! Owns: direct Arrow construction of inference headers and of each branch's record of state
//! fields as bit-exact F32 values.
//! Depends on: immutable native tensor views, typed state plans and admitted page memory.
//! Must not know: Models, Plexus, Row encoding, transport or mutable inference sessions.

use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array, StringArray, UInt64Array};

use super::{
    super::processor_state_inspection::memory::{aligned, assert_buffers, slots},
    *,
};

fn overflow() -> Report<ProcessorStatePageError> {
    Report::new(ProcessorStatePageError::Admission)
}

fn offsets(rows: usize, columns: usize) -> ReadResult<u64> {
    let entries = rows.checked_add(1).ok_or_else(overflow)?;
    let entries = entries.checked_mul(columns).ok_or_else(overflow)?;
    slots::<i32>(entries)
}

#[derive(Clone, Copy, Default)]
pub(super) struct HeaderCapacity {
    pub(super) rows: usize,
    fingerprints: usize,
    stages: usize,
    nullable: bool,
}

impl HeaderCapacity {
    pub(super) fn with_branch(self, branch: &CapturedBranch) -> ReadResult<Self> {
        let rows = self.rows.checked_add(1).ok_or_else(overflow)?;
        let fingerprint = match &branch.key {
            Some(key) => key.fingerprint().fingerprint().len() * 2,
            None => 0,
        };
        let fingerprints = self
            .fingerprints
            .checked_add(fingerprint)
            .ok_or_else(overflow)?;
        let stages = self
            .stages
            .checked_add(PersistenceStage::ReplicaConfirmed.as_ref().len())
            .ok_or_else(overflow)?;
        Ok(Self {
            rows,
            fingerprints,
            stages,
            nullable: self.nullable || branch.key.is_none(),
        })
    }

    pub(super) fn buffers(self) -> ReadResult<u64> {
        let texts = self
            .fingerprints
            .checked_add(self.stages)
            .ok_or_else(overflow)?;
        let counters = aligned(slots::<u64>(self.rows)?)?
            .checked_mul(6)
            .ok_or_else(overflow)?;
        let validity = if self.nullable {
            aligned(slots::<u8>(self.rows.div_ceil(8))?)?
        } else {
            0
        };
        let bytes = checked_add(slots::<u8>(texts)?, offsets(self.rows, 2)?)?;
        checked_add(checked_add(bytes, counters)?, validity)
    }

    pub(super) fn allocation(self) -> ReadResult<u64> {
        let columns = checked_add(slots::<StringArray>(2)?, slots::<UInt64Array>(6)?)?;
        let columns = checked_add(columns, slots::<ArrayRef>(8)?)?;
        checked_add(self.buffers()?, columns)
    }
}

/// What a `state` section of `rows` branch records holds: one contiguous `F32` values buffer for
/// each field. A field's fixed-size lists add no offsets and no validity.
#[derive(Clone, Copy)]
pub(super) struct StateCapacity<'a> {
    plan: &'a InferencerStatePlan,
    pub(super) rows: usize,
}

impl<'a> StateCapacity<'a> {
    pub(super) fn new(plan: &'a InferencerStatePlan, rows: usize) -> Self {
        Self { plan, rows }
    }

    fn elements(&self, binding: &InferencerStatePortPlan) -> ReadResult<usize> {
        self.rows.checked_mul(binding.elements).ok_or_else(overflow)
    }

    /// The bytes the section's values add to the body that carries them.
    pub(super) fn body(&self) -> ReadResult<u64> {
        let mut bytes = 0;
        for binding in &self.plan.bindings {
            bytes = checked_add(bytes, slots::<f32>(self.elements(binding)?)?)?;
        }
        Ok(bytes)
    }

    /// The buffers the section's columns allocate.
    pub(super) fn buffers(&self) -> ReadResult<u64> {
        let mut bytes = 0;
        for binding in &self.plan.bindings {
            bytes = checked_add(bytes, aligned(slots::<f32>(self.elements(binding)?)?)?)?;
        }
        Ok(bytes)
    }

    /// The column objects of `plan`'s section: for every field one values array and, for each of
    /// its axes, a fixed-size list with its item field.
    pub(super) fn objects(plan: &InferencerStatePlan) -> ReadResult<u64> {
        let mut bytes = slots::<Float32Builder>(plan.bindings.len())?;
        for binding in &plan.bindings {
            let axes = binding.schema.dimensions.len();
            let lists = checked_add(
                slots::<FixedSizeListArray>(axes)?,
                slots::<arrow_schema::Field>(axes)?,
            )?;
            let names = slots::<u8>(axes.checked_mul("item".len()).ok_or_else(overflow)?)?;
            let arrays = checked_add(
                slots::<Float32Array>(1)?,
                slots::<ArrayRef>(axes.checked_add(1).ok_or_else(overflow)?)?,
            )?;
            bytes = checked_add(bytes, checked_add(checked_add(lists, names)?, arrays)?)?;
        }
        Ok(bytes)
    }
}

pub(super) struct Headers {
    fingerprint: StringBuilder,
    incarnation: UInt64Builder,
    revision: UInt64Builder,
    persisted: UInt64Builder,
    bytes: UInt64Builder,
    confirmed: UInt64Builder,
    replicas: UInt64Builder,
    stage: StringBuilder,
}

impl Headers {
    pub(super) fn new(capacity: HeaderCapacity) -> Self {
        let rows = capacity.rows;
        Self {
            fingerprint: StringBuilder::with_capacity(rows, capacity.fingerprints),
            incarnation: UInt64Builder::with_capacity(rows),
            revision: UInt64Builder::with_capacity(rows),
            persisted: UInt64Builder::with_capacity(rows),
            bytes: UInt64Builder::with_capacity(rows),
            confirmed: UInt64Builder::with_capacity(rows),
            replicas: UInt64Builder::with_capacity(rows),
            stage: StringBuilder::with_capacity(rows, capacity.stages),
        }
    }

    pub(super) fn append_parts(&mut self, branch: &CapturedBranch, incarnation: u64, bytes: u64) {
        match &branch.key {
            Some(key) => self.fingerprint.append_value(key.fingerprint().to_string()),
            None => self.fingerprint.append_null(),
        }
        self.incarnation.append_value(incarnation);
        self.revision.append_value(branch.revision);
        self.persisted.append_value(branch.persisted);
        self.bytes.append_value(bytes);
        self.confirmed.append_value(branch.confirmed);
        self.replicas.append_value(branch.replicas);
        self.stage.append_value(branch.stage().as_ref());
    }

    pub(super) fn append(&mut self, retained: &RetainedBranch, bytes: u64) -> ReadResult<()> {
        self.append_parts(&retained.branch, retained.value()?.incarnation, bytes);
        Ok(())
    }

    /// The bytes `branch`'s header row adds to the body that carries it: its fingerprint and stage
    /// text with their offsets, and its six counters.
    pub(super) fn row_bytes(branch: &CapturedBranch) -> u64 {
        let fingerprint = match &branch.key {
            Some(key) => key.fingerprint().fingerprint().len() * 2,
            None => 0,
        };
        let texts = fingerprint
            .checked_add(PersistenceStage::ReplicaConfirmed.as_ref().len())
            .assured("a header row's text is tiny");
        let offsets = std::mem::size_of::<i32>()
            .checked_mul(2)
            .assured("two text offsets are tiny");
        let counters = std::mem::size_of::<u64>()
            .checked_mul(6)
            .assured("six counters are tiny");
        let bytes = texts.checked_add(offsets).assured("a header row is tiny");
        let bytes = bytes.checked_add(counters).assured("a header row is tiny");
        u64::try_from(bytes).assured("a header row's size fits u64")
    }

    pub(super) fn finish(
        mut self,
        total: u64,
        capacity: HeaderCapacity,
    ) -> ReadResult<ProcessorStateSectionColumns> {
        let section = ProcessorStateSectionColumns {
            section: ProcessorStateSection::Header,
            rows: total,
            payload: vec![
                StdArc::new(self.fingerprint.finish()),
                StdArc::new(self.incarnation.finish()),
                StdArc::new(self.revision.finish()),
                StdArc::new(self.persisted.finish()),
                StdArc::new(self.bytes.finish()),
                StdArc::new(self.confirmed.finish()),
                StdArc::new(self.replicas.finish()),
                StdArc::new(self.stage.finish()),
            ],
            appended: Vec::new(),
            key_fields: Vec::new(),
        };
        assert_buffers(std::slice::from_ref(&section), capacity.buffers()?);
        Ok(section)
    }
}

/// The `state` section: each returned branch's record, one column per state field in the plan's
/// order, typed as the field: `F32`, or a fixed-size list for each of its axes.
pub(super) struct State {
    values: Vec<Float32Builder>,
}

impl State {
    pub(super) fn new(capacity: StateCapacity<'_>) -> ReadResult<Self> {
        let mut values = Vec::with_capacity(capacity.plan.bindings.len());
        for binding in &capacity.plan.bindings {
            values.push(Float32Builder::with_capacity(capacity.elements(binding)?));
        }
        Ok(Self { values })
    }

    /// Copies every field of `generation`'s record, refusing a tensor of another shape than its
    /// field's.
    pub(super) fn append(
        &mut self,
        generation: &InferencerGeneration,
        plan: &InferencerStatePlan,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        for (index, (binding, values)) in plan.bindings.iter().zip(&mut self.values).enumerate() {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            values.append_slice(Self::field(generation, index, binding)?);
        }
        Ok(())
    }

    /// Appends one record a filtered read copied with [`Self::field`]: every field's values in the
    /// plan's order, one after the other.
    pub(super) fn append_record(&mut self, plan: &InferencerStatePlan, record: &[f32]) {
        let mut rest = record;
        for (binding, values) in plan.bindings.iter().zip(&mut self.values) {
            let (field, next) = rest
                .split_at_checked(binding.elements)
                .assured("a copied record holds every field of the plan it was copied for");
            values.append_slice(field);
            rest = next;
        }
    }

    /// The values of field `index` in `generation`'s record, refusing a tensor of another shape
    /// than the field's.
    pub(super) fn field<'a>(
        generation: &'a InferencerGeneration,
        index: usize,
        binding: &InferencerStatePortPlan,
    ) -> ReadResult<&'a [f32]> {
        let (shape, tensor) = generation
            .generation
            .tensor(index)
            .change_context(ProcessorStatePageError::Columns)?;
        let axes_match = shape.len() == binding.schema.dimensions.len()
            && shape.iter().zip(&binding.schema.dimensions).all(
                |(axis, dimension)| match dimension {
                    InferencerTensorDimension::Fixed(size) => {
                        u64::try_from(*axis).is_ok_and(|axis| axis == u64::from(size.get()))
                    }
                    InferencerTensorDimension::Dynamic | InferencerTensorDimension::Batch => false,
                },
            );
        if !axes_match || tensor.len() != binding.elements {
            return Err(Report::new(ProcessorStatePageError::Columns));
        }
        Ok(tensor)
    }

    /// `values` typed as `binding`'s field: `F32`, or a fixed-size list for each of its axes.
    /// `ARRAY<F32, 2, 3>` is a list of 2 lists of 3 values, so the innermost axis wraps first.
    pub(super) fn field_column(
        binding: &InferencerStatePortPlan,
        values: Float32Array,
    ) -> ReadResult<ArrayRef> {
        let mut column: ArrayRef = StdArc::new(values);
        for dimension in binding.schema.dimensions.iter().rev() {
            let InferencerTensorDimension::Fixed(size) = dimension else {
                return Err(Report::new(ProcessorStatePageError::Columns));
            };
            let size =
                i32::try_from(size.get()).change_context(ProcessorStatePageError::Columns)?;
            let item = StdArc::new(arrow_schema::Field::new(
                "item",
                column.data_type().clone(),
                false,
            ));
            column = StdArc::new(
                FixedSizeListArray::try_new(item, size, column, None)
                    .change_context(ProcessorStatePageError::Columns)?,
            );
        }
        Ok(column)
    }

    pub(super) fn finish(
        self,
        total: u64,
        capacity: StateCapacity<'_>,
    ) -> ReadResult<ProcessorStateSectionColumns> {
        let mut payload = Vec::with_capacity(self.values.len());
        for (binding, mut values) in capacity.plan.bindings.iter().zip(self.values) {
            payload.push(Self::field_column(binding, values.finish())?);
        }
        let section = ProcessorStateSectionColumns {
            section: ProcessorStateSection::State,
            rows: total,
            payload,
            appended: Vec::new(),
            key_fields: Vec::new(),
        };
        assert_buffers(std::slice::from_ref(&section), capacity.buffers()?);
        Ok(section)
    }
}
