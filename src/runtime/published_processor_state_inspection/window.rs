//! Window deadlines, accumulator facts and the production state charge.
//!
//! Layer: data plane.
//! - **Owns.** Window deadlines, accumulator facts and the production state charge.
//! - **Depends on.** Published processor snapshots, typed execution plans and bulk admission.
//! - **Must not know.** Models, Plexus, sessions or presentation formats.

use super::*;

impl WindowBranch<'_> {
    pub(super) fn build_header_and_accumulators(
        self,
        bytes: u64,
        cancellation: &Cancellation,
    ) -> ReadResult<(HeaderRow, Vec<StructureRow>)> {
        let Self {
            revision,
            snapshot,
            width,
            ..
        } = self;
        let rows = u64::try_from(snapshot.entries.len()).assured("a retained row count fits u64");
        let mut due = match (snapshot.entries.first(), width) {
            (Some(first), Some(width)) => {
                Some(checked_add_duration_to_timestamp(first.timestamp, width))
            }
            _ => None,
        };
        let mut structures = Vec::with_capacity(self.plan.demands().len());
        let mut slot = 0_usize;
        for (index, (demand, state)) in self
            .plan
            .demands()
            .iter()
            .zip(&self.snapshot.accumulators)
            .enumerate()
        {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let arity = if demand.arguments.second().is_some() {
                2
            } else {
                1
            };
            let mut count = self.count_contributions(slot, arity, demand.storage, cancellation)?;
            if let WindowAccumulatorSnapshot::LinearHistogram { delayed_removals } = state {
                count = count
                    .checked_add(
                        u64::try_from(delayed_removals.len()).assured("retained removals fit u64"),
                    )
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
                for removal in delayed_removals {
                    cancellation
                        .check()
                        .change_context(ProcessorStatePageError::Admission)?;
                    due = Some(match due {
                        Some(current) => current.min(removal.expires_at),
                        None => removal.expires_at,
                    });
                }
            }
            structures.push(StructureRow {
                index: u32::try_from(index)
                    .map_err(|_| Report::new(ProcessorStatePageError::Columns))?,
                kind: demand.storage,
                count,
            });
            slot = slot
                .checked_add(arity)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
        }
        let header = HeaderRow {
            revision,
            rows,
            first: snapshot.entries.first().map(|entry| entry.sequence),
            next: snapshot.next_sequence,
            incarnation: snapshot.incarnation,
            due,
            bytes,
        };
        Ok((header, structures))
    }

    pub(super) fn append_metadata(
        self,
        page: &mut PublishedPage,
        bytes: u64,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        let (header, structures) = self.build_header_and_accumulators(bytes, cancellation)?;
        for structure in structures {
            let first = page.structures.is_empty();
            let charge = structure_row_charge(structure.kind, first, 0)?;
            page.reserve_metadata(charge.columns, charge.body, first)?;
            page.reserve_run(ProcessorStateSection::Accumulators, self.key)?;
            page_memory::VecGrowth::reserve(&mut page.memory, &mut page.structures)?;
            page.structures.push(structure);
        }
        let first = page.headers.is_empty();
        let charge = header_row_charge(first, 0)?;
        page.reserve_metadata(charge.columns, charge.body, first)?;
        page.reserve_run(ProcessorStateSection::Header, self.key)?;
        page_memory::VecGrowth::reserve(&mut page.memory, &mut page.headers)?;
        page.headers.push(header);
        Ok(())
    }

    /// Count retained rows with present arguments, including every row for a counter.
    fn count_contributions(
        &self,
        slot: usize,
        arity: usize,
        storage: WindowAggregateStorageKind,
        cancellation: &Cancellation,
    ) -> ReadResult<u64> {
        let mut count = 0_u64;
        for entry in &self.snapshot.entries {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let batch = entry.arguments.batch().batch();
            let row = entry.arguments.row_index();
            let mut present = true;
            for offset in 0..arity {
                let position = slot
                    .checked_add(offset)
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
                let column = batch
                    .columns()
                    .get(position)
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
                present &= column.is_valid(row);
            }
            if present || storage == WindowAggregateStorageKind::Counter {
                count = count
                    .checked_add(1)
                    .assured("contributing rows do not exceed retained rows");
            }
        }
        Ok(count)
    }
}

pub(super) fn header_row_charge(first: bool, slot: u64) -> ReadResult<PublishedRowCharge> {
    let values = page_memory::slots::<u64>(7)?;
    let nulls = page_memory::bitmap(1, first)?
        .checked_mul(3)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
    let columns = add_bytes(page_memory::fixed_columns(values, 7, first)?, nulls)?;
    let validity = page_memory::slots::<u8>(3)?;
    let body = add_bytes(values, validity)?;
    Ok(PublishedRowCharge {
        logical: body,
        columns,
        slot,
        body,
    })
}

pub(super) fn structure_row_charge(
    kind: WindowAggregateStorageKind,
    first: bool,
    slot: u64,
) -> ReadResult<PublishedRowCharge> {
    let fixed = add_bytes(page_memory::slots::<u32>(1)?, page_memory::slots::<u64>(1)?)?;
    let text = page_memory::slots::<u8>(kind.as_ref().len())?;
    let text = add_bytes(text, page_memory::offset_slots(1, first)?)?;
    let body = add_bytes(fixed, text)?;
    let columns = add_bytes(page_memory::fixed_columns(fixed, 2, first)?, text)?;
    Ok(PublishedRowCharge {
        logical: body,
        columns,
        slot,
        body,
    })
}

/// The state charge of `snapshot`, counted as its branch counts it, or nothing when the page goes
/// without the memory counting takes.
pub(super) fn snapshot_charge(
    snapshot: &WindowProcessorStateSnapshot,
    plan: &WindowAccumulatorPlan,
    charging: Charging,
    memory: &mut Reservation,
    cancellation: &Cancellation,
) -> ReadResult<Option<u64>> {
    use std::collections::hash_map::Entry;
    let mut arguments = ahash::HashMap::default();
    let mut charge = WindowStateCharge::new(plan);
    for entry in &snapshot.entries {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        if !charging.grow(memory, 160)? {
            return Ok(None);
        }
        let key = Arc::as_ptr(entry.arguments.batch());
        let columns = match arguments.entry(key) {
            Entry::Occupied(entry) => Arc::clone(entry.get()),
            Entry::Vacant(slot) => {
                let columns = u64::try_from(entry.arguments.batch().batch().num_columns())
                    .assured("an argument column count fits u64");
                let decoding = columns
                    .checked_mul(256)
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
                let slot_bytes = page_memory::slots::<WindowArgumentColumns>(1)?;
                if !charging.grow(memory, add_bytes(slot_bytes, decoding)?)? {
                    return Ok(None);
                }
                let decoded =
                    WindowArgumentColumns::from_snapshot_batch(plan, entry.arguments.batch())
                        .change_context(ProcessorStatePageError::Columns)?;
                let decoded = Arc::new(decoded);
                slot.insert(decoded.clone());
                decoded
            }
        };
        charge.admit(&entry.key, &entry.record, &columns);
    }
    let bytes = charge
        .finish()
        .change_context(ProcessorStatePageError::Columns)?;
    let bytes = u64::try_from(bytes)
        .map_err(|error| Report::new(error).change_context(ProcessorStatePageError::Admission))?;
    Ok(Some(bytes))
}
