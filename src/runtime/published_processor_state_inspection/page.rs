//! Retained record ordering, bounded paging and complete selected-state counts.
//!
//! Layer: data plane.
//! - **Owns.** Retained record ordering, bounded paging and complete selected-state counts.
//! - **Depends on.** Published processor snapshots, typed execution plans and bulk admission.
//! - **Must not know.** Models, Plexus, sessions or presentation formats.

use super::*;

pub(super) struct PublishedPageRequest {
    pub(super) branches: Vec<OpenBranch>,
    pub(super) plan: ReadPlan,
    pub(super) table: Option<ProcessorStateSection>,
    pub(super) now: Timestamp,
    pub(super) after: Option<(Option<nervix_models::BranchKeyFingerprint>, u64)>,
    pub(super) bounds: ProcessorStatePageBounds,
    pub(super) memory: Reservation,
}

impl PublishedPage {
    pub(super) fn build(
        request: PublishedPageRequest,
        cancellation: &Cancellation,
    ) -> ReadResult<ProcessorStatePage> {
        let PublishedPageRequest {
            branches,
            plan,
            table,
            now,
            after,
            bounds,
            memory,
        } = request;
        let start = match after {
            Some((_, offset)) => offset,
            None => 0,
        };
        let metadata = bounds.rows != 0 && table.is_none();
        let mut page = Self {
            skip: start,
            rows_left: bounds.rows,
            bytes_left: bounds.bytes,
            returned: 0,
            previous_branch: None,
            last_branch: None,
            counts: StateInspectionCounts::default(),
            resident: StateMemoryMeasure::default(),
            generation: 0,
            digest: nervix_crypto::digest::Sha256::new(),
            keys: Vec::new(),
            windows: Vec::new(),
            headers: Vec::new(),
            structures: Vec::new(),
            runs: Vec::new(),
            examined_offsets: Vec::new(),
            column_bytes: 0,
            memory,
            reply: bounds.reply,
            bodies: 0,
        };
        if let PageReply::Remote { descriptor, .. } = page.reply {
            reserve_bytes(&mut page.memory, descriptor)?;
        }
        let decoded_count = branches
            .iter()
            .filter(|branch| matches!(&branch.state, OpenState::Window(WindowRead::Decoded { .. })))
            .count();
        reserve_bytes(
            &mut page.memory,
            page_memory::slots::<AdmittedWindowSnapshot>(decoded_count)?,
        )?;
        page.digest
            .update(b"nervix/state-inspection/published-processors");
        // Every selected branch is counted, and its metadata charged, before any retained row is
        // admitted. A page ends before a row the bulk class cannot hold, so rows never take the
        // memory the complete counts and every branch's metadata need.
        reserve_bytes(
            &mut page.memory,
            page_memory::slots::<CountedRows<'_>>(branches.len())?,
        )?;
        let mut counted = Vec::with_capacity(branches.len());
        for branch in &branches {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let rows = page.count_branch(branch, &plan, table, now, metadata, cancellation)?;
            counted.push(rows);
        }
        if start > page.counts.rows
            || after.is_some_and(|(branch, _)| branch != page.previous_branch)
        {
            return Err(Report::new(ProcessorStatePageError::Position));
        }
        for rows in counted {
            page.admit_rows(rows, &plan, cancellation)?;
        }
        let offset = start
            .checked_add(page.returned)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Position))?;
        let sections = page.sections(&plan, table, cancellation)?;
        let columns = sections.iter().flat_map(|section| section.columns());
        page_memory::assert_buffers(columns, page.column_bytes);
        let mut windows = Vec::with_capacity(decoded_count);
        for branch in branches {
            if let OpenState::Window(WindowRead::Decoded { admitted, .. }) = branch.state {
                windows.push(*admitted);
            }
        }
        page.finish(offset, sections, windows)
    }

    /// Builds a filtered page asynchronously, evaluating `where_filter` over bounded Arrow chunks
    /// behind `CpuSemaphore::DataPath` and applying `LIMIT` on matching rows on the owner.
    pub(super) async fn build_filtered(
        executor: &Executor,
        request: PublishedPageRequest,
        where_filter: ProcessorStateTableFilter,
    ) -> ReadResult<ProcessorStatePage> {
        let PublishedPageRequest {
            branches,
            plan,
            table,
            now,
            after,
            bounds,
            memory,
        } = request;
        let start = match after {
            Some((_, offset)) => offset,
            None => 0,
        };
        let mut page = Self {
            skip: start,
            rows_left: bounds.rows,
            bytes_left: bounds.bytes,
            returned: 0,
            previous_branch: None,
            last_branch: None,
            counts: StateInspectionCounts::default(),
            resident: StateMemoryMeasure::default(),
            generation: 0,
            digest: nervix_crypto::digest::Sha256::new(),
            keys: Vec::new(),
            windows: Vec::new(),
            headers: Vec::new(),
            structures: Vec::new(),
            runs: Vec::new(),
            examined_offsets: Vec::new(),
            column_bytes: 0,
            memory,
            reply: bounds.reply,
            bodies: 0,
        };
        if let PageReply::Remote { descriptor, .. } = page.reply {
            reserve_bytes(&mut page.memory, descriptor)?;
        }
        let decoded_count = branches
            .iter()
            .filter(|branch| matches!(&branch.state, OpenState::Window(WindowRead::Decoded { .. })))
            .count();
        reserve_bytes(
            &mut page.memory,
            page_memory::slots::<AdmittedWindowSnapshot>(decoded_count)?,
        )?;
        page.digest
            .update(b"nervix/state-inspection/published-processors");
        reserve_bytes(
            &mut page.memory,
            page_memory::slots::<CountedRows<'_>>(branches.len())?,
        )?;
        let cancellation = Cancellation::cooperative();
        let mut counted = Vec::with_capacity(branches.len());
        let mut branch_starts = Vec::with_capacity(branches.len());
        for branch in &branches {
            nervix_primitives::task::consume_budget().await;
            branch_starts.push(page.counts.rows);
            let rows = page.count_branch(branch, &plan, table, now, false, &cancellation)?;
            counted.push(rows);
        }
        if start > page.counts.rows
            || after.is_some_and(|(branch, _)| branch != page.previous_branch)
        {
            return Err(Report::new(ProcessorStatePageError::Position));
        }
        let mut full = page.rows_left == 0;
        for (rows, branch_start) in counted.into_iter().zip(branch_starts) {
            if full {
                break;
            }
            page.admit_filtered_rows(
                executor,
                rows,
                branch_start,
                &plan,
                &where_filter,
                &mut full,
            )
            .await?;
        }
        let offset = if !full {
            page.counts.rows
        } else if let Some(&last_examined) = page.examined_offsets.last() {
            last_examined
                .checked_add(1)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Position))?
        } else {
            start
        };
        let sections = page.sections(&plan, table, &cancellation)?;
        let columns = sections.iter().flat_map(|section| section.columns());
        page_memory::assert_buffers(columns, page.column_bytes);
        let mut windows = Vec::with_capacity(decoded_count);
        for branch in branches {
            if let OpenState::Window(WindowRead::Decoded { admitted, .. }) = branch.state {
                windows.push(*admitted);
            }
        }
        page.finish(offset, sections, windows)
    }

    /// Counts one selected `branch` into the page's identity, generation and complete counts,
    /// charging its metadata, and returns the rows it holds for admission.
    fn count_branch<'a>(
        &mut self,
        branch: &'a OpenBranch,
        plan: &'a ReadPlan,
        table: Option<ProcessorStateSection>,
        now: Timestamp,
        metadata: bool,
        cancellation: &Cancellation,
    ) -> ReadResult<CountedRows<'a>> {
        let fingerprint = branch.key.as_ref().map(BranchKey::fingerprint);
        match fingerprint {
            Some(value) => {
                self.digest.update(&[1]);
                self.digest.update(value.fingerprint());
            }
            None => self.digest.update(&[0]),
        }
        self.digest.update(&branch.revision.to_be_bytes());
        self.digest.update(&branch.registration);
        self.generation = self.generation.max(branch.revision);
        self.counts.branches = self
            .counts
            .branches
            .checked_add(u64::from(fingerprint.is_some()))
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        match (&branch.state, plan) {
            (
                OpenState::Keys(generation),
                ReadPlan::Keys {
                    max_time,
                    masked_widths,
                    ..
                },
            ) => self.count_keys(
                &branch.key,
                generation,
                *max_time,
                now,
                masked_widths,
                cancellation,
            ),
            (OpenState::Window(source), ReadPlan::Window { plan, width, .. }) => {
                let snapshot = source
                    .snapshot()?
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Unrestored))?;
                let resident = match source {
                    WindowRead::Published(_) => Some(snapshot),
                    WindowRead::Decoded { source, .. } => match &source.value {
                        Some(WindowPublishedSnapshot::Sealed(sealed)) => {
                            self.resident.add_private(sealed.private_bytes());
                            sealed.restored.as_ref()
                        }
                        _ => return Err(Report::new(ProcessorStatePageError::Columns)),
                    },
                };
                let window = WindowBranch {
                    key: &branch.key,
                    revision: branch.revision,
                    snapshot,
                    plan,
                    width: *width,
                };
                self.count_window(window, table, metadata, resident, cancellation)
            }
            _ => Err(Report::new(ProcessorStatePageError::Columns)),
        }
    }

    /// The finished page at `offset`, with its `sections` and the decoded `windows` its rows
    /// borrow. For a reply to another node its memory splits into what the rows hold and what
    /// the page set aside for encoding the reply.
    fn finish(
        self,
        offset: u64,
        sections: Vec<ProcessorStateSectionColumns>,
        windows: Vec<AdmittedWindowSnapshot>,
    ) -> ReadResult<ProcessorStatePage> {
        let (reservation, reply) = match self.reply {
            PageReply::Local => (self.memory, None),
            PageReply::Remote {
                descriptor,
                framing,
                ..
            } => {
                let (descriptor, rest) = self
                    .memory
                    .split(descriptor)
                    .change_context(ProcessorStatePageError::Admission)?;
                let (bodies, rest) = rest
                    .split(self.bodies)
                    .change_context(ProcessorStatePageError::Admission)?;
                let reply = ReplyMemory {
                    descriptor,
                    bodies,
                    framing,
                };
                (rest, Some(reply))
            }
        };
        Ok(ProcessorStatePage {
            partition_catalog: nervix_models::StateInspectionKeyCatalog::Unrequested,
            fingerprint: self.digest.finish(),
            generation: self.generation,
            counts: StateInspectionCounts {
                resident_memory: Some(self.resident.report()),
                ..self.counts
            },
            offset,
            last_branch: self.last_branch,
            more: offset < self.counts.rows,
            examined_offsets: self.examined_offsets,
            runs: self.runs,
            sections,
            memory: Some(ProcessorStatePageMemory {
                _reservation: reservation,
                _windows: windows,
                reply,
            }),
        })
    }

    /// Sets `bytes` aside for the bodies of the page's reply to another node.
    fn set_aside_bodies(&mut self, bytes: u64) -> ReadResult<()> {
        reserve_bytes(&mut self.memory, bytes)?;
        self.bodies = add_bytes(self.bodies, bytes)?;
        Ok(())
    }

    /// Charges one metadata row's buffers and its remote body independently. Metadata is required
    /// for every selected branch even on a page whose retained rows stop early.
    pub(super) fn reserve_metadata(
        &mut self,
        columns: u64,
        body: u64,
        first_in_section: bool,
    ) -> ReadResult<()> {
        reserve_bytes(&mut self.memory, columns)?;
        self.column_bytes = add_bytes(self.column_bytes, columns)?;
        if let PageReply::Remote { framing, .. } = self.reply {
            let body = if first_in_section {
                add_bytes(body, framing)?
            } else {
                body
            };
            self.set_aside_bodies(body)?;
        }
        Ok(())
    }

    pub(super) fn reserve_run(
        &mut self,
        section: ProcessorStateSection,
        key: &Option<BranchKey>,
    ) -> ReadResult<()> {
        let growth = self.run_growth(section, key)?;
        reserve_bytes(&mut self.memory, growth.bytes)?;
        growth.allocate(&mut self.runs);
        extend_runs(&mut self.runs, section, key);
        Ok(())
    }

    fn run_growth(
        &self,
        section: ProcessorStateSection,
        key: &Option<BranchKey>,
    ) -> ReadResult<page_memory::VecGrowth> {
        let continues = self
            .runs
            .last()
            .is_some_and(|run| run.continues(section, key));
        page_memory::VecGrowth::next(&self.runs, usize::from(!continues))
    }

    fn skip_branch(&mut self, key: &Option<BranchKey>, rows: usize) -> ReadResult<usize> {
        let rows = u64::try_from(rows).assured("resident rows fit u64");
        self.counts.rows = self
            .counts
            .rows
            .checked_add(rows)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        if self.skip > 0 && self.skip <= rows {
            self.previous_branch = key.as_ref().map(BranchKey::fingerprint);
        }
        let skipped = self.skip.min(rows);
        self.skip = self
            .skip
            .checked_sub(skipped)
            .verified("skipped does not exceed the remaining offset");
        usize::try_from(skipped).map_err(|_| Report::new(ProcessorStatePageError::Position))
    }

    fn count_bytes(&mut self, bytes: u64) -> ReadResult<()> {
        self.counts.bytes = self
            .counts
            .bytes
            .checked_add(bytes)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        Ok(())
    }

    /// Whether the next row of `section` joins the page. The page ends at its row or byte
    /// allowance, and where its share has no room now for everything the row needs to finish: its
    /// columns and, when another node reads the page, its body. That leaves the read a
    /// continuation. A page's first row is required instead, since without it the read makes no
    /// progress: a share without room for it runs the read again within a larger one.
    fn admit(
        &mut self,
        key: &Option<BranchKey>,
        section: ProcessorStateSection,
        row: PublishedRowCharge,
    ) -> ReadResult<bool> {
        if self.rows_left == 0 || row.logical > self.bytes_left {
            self.rows_left = 0;
            return Ok(false);
        }
        let growth = self.run_growth(section, key)?;
        let charge = add_bytes(add_bytes(row.columns, growth.bytes)?, row.slot)?;
        // The peer stream also needs the row's body.
        let body = match self.reply {
            PageReply::Local => 0,
            PageReply::Remote { framing, .. } if self.returned == 0 => {
                add_bytes(row.body, framing)?
            }
            PageReply::Remote { .. } => row.body,
        };
        let bodies = add_bytes(self.bodies, body)?;
        if self.returned != 0 && !self.reply.optional_bodies_fit(bodies) {
            self.rows_left = 0;
            return Ok(false);
        }
        let charge = add_bytes(charge, body)?;
        let target = add_bytes(self.memory.bytes(), charge)?;
        if self.returned == 0 {
            self.memory
                .grow_to(target)
                .change_context(ProcessorStatePageError::Admission)?;
        } else if self.memory.try_grow_to(target).is_err() {
            self.rows_left = 0;
            return Ok(false);
        }
        self.rows_left = self
            .rows_left
            .checked_sub(1)
            .verified("a full page returned above");
        self.bytes_left = self
            .bytes_left
            .checked_sub(row.logical)
            .verified("a row beyond the byte allowance returned above");
        self.returned = self
            .returned
            .checked_add(1)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        self.last_branch = key.as_ref().map(BranchKey::fingerprint);
        self.bodies = bodies;
        self.column_bytes = add_bytes(self.column_bytes, row.columns)?;
        growth.allocate(&mut self.runs);
        extend_runs(&mut self.runs, section, key);
        Ok(true)
    }

    /// Counts one branch's live keys and their bytes, and how many of them a resumed page skips.
    fn count_keys<'a>(
        &mut self,
        branch: &'a Option<BranchKey>,
        generation: &'a Generation<PublishedKeys>,
        max_time: std::time::Duration,
        now: Timestamp,
        masked_widths: &[u64],
        cancellation: &Cancellation,
    ) -> ReadResult<CountedRows<'a>> {
        // The publication is oldest first. Expiry changes what can suppress a duplicate even when
        // no new input caused the owning task to prune its expired prefix yet.
        let mut expired = 0_usize;
        for key in &generation.value.keys {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            if checked_add_duration_to_timestamp(key.seen_at, max_time) > now {
                break;
            }
            expired = expired
                .checked_add(1)
                .assured("the prefix is within an addressable generation");
        }
        self.digest.update(
            &u64::try_from(expired)
                .assured("an addressable prefix fits u64")
                .to_be_bytes(),
        );
        self.resident
            .add_private(state_slots::<PublishedDeduplicatorKey>(
                generation.value.keys.capacity(),
            ));
        for key in &generation.value.keys {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            self.resident.add_private(key.key.state_allocation_bytes());
        }
        self.resident.add_private(generation.owner_bytes);
        let active = &generation.value.keys[expired..];
        let skipped = self.skip_branch(branch, active.len())?;
        for key in active {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let bytes = key
                .key
                .estimated_bytes(masked_widths)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
            self.count_bytes(bytes)?;
        }
        Ok(CountedRows::Keys {
            branch,
            keys: active,
            skipped,
        })
    }

    /// Counts one branch's retained rows and its state charge, and admits its metadata.
    fn count_window<'a>(
        &mut self,
        window: WindowBranch<'a>,
        table: Option<ProcessorStateSection>,
        metadata: bool,
        resident: Option<&WindowProcessorStateSnapshot>,
        cancellation: &Cancellation,
    ) -> ReadResult<CountedRows<'a>> {
        let WindowBranch {
            key: branch,
            revision: _,
            snapshot,
            plan,
            width: _,
        } = window;
        if snapshot.accumulators.len() != plan.demands().len() {
            return Err(Report::new(ProcessorStatePageError::Columns));
        }
        match snapshot.incarnation {
            Some(value) => {
                self.digest.update(&[1]);
                self.digest.update(&value.to_be_bytes());
            }
            None => self.digest.update(&[0]),
        }
        for entry in &snapshot.entries {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            if &entry.key != branch {
                return Err(Report::new(ProcessorStatePageError::Columns));
            }
        }
        if let Some(resident) = resident {
            self.count_window_memory(resident, cancellation)?;
        }
        let charge = window::snapshot_charge(
            snapshot,
            plan,
            Charging::Required,
            &mut self.memory,
            cancellation,
        )?
        .assured("a required charge is admitted or refused with an error");
        self.count_bytes(charge)?;
        match table {
            Some(ProcessorStateSection::Header) => {
                let skipped = self.skip_branch(branch, 1)?;
                let (header, _) = window.build_header_and_accumulators(charge, cancellation)?;
                Ok(CountedRows::WindowHeader {
                    branch,
                    header,
                    skipped,
                })
            }
            Some(ProcessorStateSection::Accumulators) => {
                let (_, structures) = window.build_header_and_accumulators(charge, cancellation)?;
                let skipped = self.skip_branch(branch, structures.len())?;
                Ok(CountedRows::WindowAccumulators {
                    branch,
                    structures,
                    skipped,
                })
            }
            Some(ProcessorStateSection::Rows) | None => {
                let skipped = self.skip_branch(branch, snapshot.entries.len())?;
                if metadata {
                    window.append_metadata(self, charge, cancellation)?;
                }
                Ok(CountedRows::Window {
                    branch,
                    snapshot,
                    skipped,
                })
            }
            Some(_) => Err(Report::new(ProcessorStatePageError::Columns)),
        }
    }

    fn count_window_memory(
        &mut self,
        snapshot: &WindowProcessorStateSnapshot,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        self.resident.add_private(snapshot.live_private_bytes);
        let mut input_batches = ahash::HashSet::default();
        let mut argument_batches = ahash::HashSet::default();
        for entry in &snapshot.entries {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            if input_batches.insert(Arc::as_ptr(entry.record.batch())) {
                self.resident.include_input(entry.record.batch());
            }
            if argument_batches.insert(Arc::as_ptr(entry.arguments.batch())) {
                self.resident
                    .include_argument_batch(entry.arguments.batch());
            }
        }
        Ok(())
    }

    /// Admits one counted branch's rows, past those a resumed page skips, until a bound ends the
    /// page.
    fn admit_rows(
        &mut self,
        rows: CountedRows<'_>,
        plan: &ReadPlan,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        if self.rows_left == 0 {
            return Ok(());
        }
        match rows {
            CountedRows::Keys {
                branch,
                keys,
                skipped,
            } => self.admit_key_rows(branch, keys, skipped, plan, cancellation),
            CountedRows::Window {
                branch,
                snapshot,
                skipped,
            } => self.admit_window_rows(branch, snapshot, skipped, cancellation),
            CountedRows::WindowHeader {
                branch,
                header,
                skipped,
            } => self.admit_window_header_row(branch, header, skipped),
            CountedRows::WindowAccumulators {
                branch,
                structures,
                skipped,
            } => self.admit_window_accumulator_rows(branch, structures, skipped, cancellation),
        }
    }

    fn try_admit_key_row(
        &mut self,
        branch: &Option<BranchKey>,
        key: &PublishedDeduplicatorKey,
        fields: &[FieldRef],
        masked_widths: &[u64],
    ) -> ReadResult<bool> {
        let bytes = key
            .key
            .estimated_bytes(masked_widths)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
        let first = self.keys.is_empty();
        let mut columns = page_memory::fixed_columns(page_memory::slots::<i64>(1)?, 1, first)?;
        if key.key.parts().len() != fields.len() {
            return Err(Report::new(ProcessorStatePageError::Columns));
        }
        for (field, part) in fields.iter().zip(key.key.parts()) {
            columns = add_bytes(
                columns,
                page_memory::key_part(part, field.data_type(), first)?,
            )?;
        }
        let growth = page_memory::VecGrowth::next(&self.keys, 1)?;
        let row = PublishedRowCharge {
            logical: bytes,
            columns,
            slot: growth.bytes,
            body: columns,
        };
        if !self.admit(branch, ProcessorStateSection::Keys, row)? {
            return Ok(false);
        }
        growth.allocate(&mut self.keys);
        self.keys.push(KeyRow {
            key: key.key.clone(),
            seen_at: key.seen_at,
        });
        Ok(true)
    }

    fn try_admit_window_row(
        &mut self,
        branch: &Option<BranchKey>,
        entry: &crate::runtime::WindowEntrySnapshot,
    ) -> ReadResult<bool> {
        let input = held_row_bytes(&entry.record);
        let arguments = held_row_bytes(&entry.arguments);
        let bytes = add_bytes(input, arguments)?;
        let fixed = page_memory::slots::<u64>(2)?;
        let bytes = add_bytes(bytes, fixed)?;
        let first = self.windows.is_empty();
        let columns = page_memory::payload_row(&entry.record, first)?;
        let columns = add_bytes(columns, page_memory::payload_row(&entry.arguments, first)?)?;
        let columns = add_bytes(columns, page_memory::fixed_columns(fixed, 2, first)?)?;
        let growth = page_memory::VecGrowth::next(&self.windows, 1)?;
        let row = PublishedRowCharge {
            logical: bytes,
            columns,
            slot: growth.bytes,
            body: bytes,
        };
        if !self.admit(branch, ProcessorStateSection::Rows, row)? {
            return Ok(false);
        }
        growth.allocate(&mut self.windows);
        self.windows.push(WindowRow {
            entry: entry.clone(),
        });
        Ok(true)
    }

    fn try_admit_structure_row(
        &mut self,
        branch: &Option<BranchKey>,
        structure: StructureRow,
    ) -> ReadResult<bool> {
        let first = self.structures.is_empty();
        let growth = page_memory::VecGrowth::next(&self.structures, 1)?;
        let row = window::structure_row_charge(structure.kind, first, growth.bytes)?;
        if !self.admit(branch, ProcessorStateSection::Accumulators, row)? {
            return Ok(false);
        }
        growth.allocate(&mut self.structures);
        self.structures.push(structure);
        Ok(true)
    }

    fn admit_key_rows(
        &mut self,
        branch: &Option<BranchKey>,
        keys: &[PublishedDeduplicatorKey],
        skipped: usize,
        plan: &ReadPlan,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        let ReadPlan::Keys {
            fields,
            masked_widths,
            ..
        } = plan
        else {
            return Err(Report::new(ProcessorStatePageError::Columns));
        };
        for key in keys.iter().skip(skipped) {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            if !self.try_admit_key_row(branch, key, fields, masked_widths)? {
                break;
            }
        }
        Ok(())
    }

    fn admit_window_rows(
        &mut self,
        branch: &Option<BranchKey>,
        snapshot: &WindowProcessorStateSnapshot,
        skipped: usize,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        for entry in snapshot.entries.iter().skip(skipped) {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            if !self.try_admit_window_row(branch, entry)? {
                break;
            }
        }
        Ok(())
    }

    fn admit_window_header_row(
        &mut self,
        branch: &Option<BranchKey>,
        header: HeaderRow,
        skipped: usize,
    ) -> ReadResult<()> {
        if skipped == 0 {
            let first = self.headers.is_empty();
            let growth = page_memory::VecGrowth::next(&self.headers, 1)?;
            let row = window::header_row_charge(first, growth.bytes)?;
            if self.admit(branch, ProcessorStateSection::Header, row)? {
                growth.allocate(&mut self.headers);
                self.headers.push(header);
            }
        }
        Ok(())
    }

    fn admit_window_accumulator_rows(
        &mut self,
        branch: &Option<BranchKey>,
        structures: Vec<StructureRow>,
        skipped: usize,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        for structure in structures.into_iter().skip(skipped) {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            if !self.try_admit_structure_row(branch, structure)? {
                break;
            }
        }
        Ok(())
    }

    async fn admit_filtered_rows(
        &mut self,
        executor: &Executor,
        rows: CountedRows<'_>,
        branch_start: u64,
        plan: &ReadPlan,
        where_filter: &ProcessorStateTableFilter,
        full: &mut bool,
    ) -> ReadResult<()> {
        match rows {
            CountedRows::Keys {
                branch,
                keys,
                skipped,
            } => {
                self.admit_filtered_key_rows(
                    executor,
                    FilteredBranchSlice {
                        branch,
                        branch_start,
                        skipped,
                        where_filter,
                    },
                    keys,
                    plan,
                    full,
                )
                .await
            }
            CountedRows::Window {
                branch,
                snapshot,
                skipped,
            } => {
                self.admit_filtered_window_rows(
                    executor,
                    FilteredBranchSlice {
                        branch,
                        branch_start,
                        skipped,
                        where_filter,
                    },
                    snapshot,
                    plan,
                    full,
                )
                .await
            }
            CountedRows::WindowHeader {
                branch,
                header,
                skipped,
            } => {
                self.admit_filtered_window_header(
                    executor,
                    FilteredBranchSlice {
                        branch,
                        branch_start,
                        skipped,
                        where_filter,
                    },
                    header,
                    full,
                )
                .await
            }
            CountedRows::WindowAccumulators {
                branch,
                structures,
                skipped,
            } => {
                self.admit_filtered_window_accumulators(
                    executor,
                    FilteredBranchSlice {
                        branch,
                        branch_start,
                        skipped,
                        where_filter,
                    },
                    &structures,
                    full,
                )
                .await
            }
        }
    }

    async fn admit_filtered_key_rows(
        &mut self,
        executor: &Executor,
        slice: FilteredBranchSlice<'_>,
        keys: &[PublishedDeduplicatorKey],
        plan: &ReadPlan,
        full: &mut bool,
    ) -> ReadResult<()> {
        let ReadPlan::Keys {
            fields,
            masked_widths,
            ..
        } = plan
        else {
            return Err(Report::new(ProcessorStatePageError::Columns));
        };
        if slice.skipped >= keys.len() {
            return Ok(());
        }
        let branch_matches =
            eval_branch_invariant(executor, slice.where_filter, slice.branch).await?;
        if branch_matches == Some(false) {
            return Ok(());
        }
        let mut examined = slice
            .branch_start
            .checked_add(u64::try_from(slice.skipped).assured("skip fits u64"))
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        for chunk in keys[slice.skipped..].chunks(STATE_TABLE_FILTER_CHUNK_ROWS) {
            let matched = match branch_matches {
                Some(true) => (0..chunk.len()).collect(),
                _ => {
                    evaluate_keys_chunk(executor, slice.where_filter, slice.branch, fields, chunk)
                        .await?
                }
            };
            for idx in matched {
                if !self.try_admit_key_row(slice.branch, &chunk[idx], fields, masked_widths)? {
                    *full = true;
                    return Ok(());
                }
                if self.record_examined_offset(examined, idx)? {
                    *full = true;
                    return Ok(());
                }
            }
            examined = examined
                .checked_add(u64::try_from(chunk.len()).assured("chunk len fits u64"))
                .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        }
        Ok(())
    }

    async fn admit_filtered_window_rows(
        &mut self,
        executor: &Executor,
        slice: FilteredBranchSlice<'_>,
        snapshot: &WindowProcessorStateSnapshot,
        plan: &ReadPlan,
        full: &mut bool,
    ) -> ReadResult<()> {
        let ReadPlan::Window { input, .. } = plan else {
            return Err(Report::new(ProcessorStatePageError::Columns));
        };
        if slice.skipped >= snapshot.entries.len() {
            return Ok(());
        }
        let branch_matches =
            eval_branch_invariant(executor, slice.where_filter, slice.branch).await?;
        if branch_matches == Some(false) {
            return Ok(());
        }
        let input_cols = input.fields().len();
        let mut examined = slice
            .branch_start
            .checked_add(u64::try_from(slice.skipped).assured("skip fits u64"))
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        for chunk in snapshot.entries[slice.skipped..].chunks(STATE_TABLE_FILTER_CHUNK_ROWS) {
            let matched = match branch_matches {
                Some(true) => (0..chunk.len()).collect(),
                _ => {
                    evaluate_window_rows_chunk(
                        executor,
                        slice.where_filter,
                        slice.branch,
                        input_cols,
                        chunk,
                    )
                    .await?
                }
            };
            for idx in matched {
                if !self.try_admit_window_row(slice.branch, &chunk[idx])? {
                    *full = true;
                    return Ok(());
                }
                if self.record_examined_offset(examined, idx)? {
                    *full = true;
                    return Ok(());
                }
            }
            examined = examined
                .checked_add(u64::try_from(chunk.len()).assured("chunk len fits u64"))
                .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        }
        Ok(())
    }

    async fn admit_filtered_window_header(
        &mut self,
        executor: &Executor,
        slice: FilteredBranchSlice<'_>,
        header: HeaderRow,
        full: &mut bool,
    ) -> ReadResult<()> {
        if slice.skipped != 0 {
            return Ok(());
        }
        let matched =
            match eval_branch_invariant(executor, slice.where_filter, slice.branch).await? {
                Some(matches) => matches,
                None => !evaluate_window_header_chunk(
                    executor,
                    slice.where_filter,
                    slice.branch,
                    std::slice::from_ref(&header),
                )
                .await?
                .is_empty(),
            };
        if matched {
            let first = self.headers.is_empty();
            let growth = page_memory::VecGrowth::next(&self.headers, 1)?;
            let row = window::header_row_charge(first, growth.bytes)?;
            if !self.admit(slice.branch, ProcessorStateSection::Header, row)? {
                *full = true;
                return Ok(());
            }
            growth.allocate(&mut self.headers);
            self.headers.push(header);
            self.examined_offsets.push(slice.branch_start);
            if self.rows_left == 0 {
                *full = true;
            }
        }
        Ok(())
    }

    async fn admit_filtered_window_accumulators(
        &mut self,
        executor: &Executor,
        slice: FilteredBranchSlice<'_>,
        structures: &[StructureRow],
        full: &mut bool,
    ) -> ReadResult<()> {
        if slice.skipped >= structures.len() {
            return Ok(());
        }
        let branch_matches =
            eval_branch_invariant(executor, slice.where_filter, slice.branch).await?;
        if branch_matches == Some(false) {
            return Ok(());
        }
        let mut examined = slice
            .branch_start
            .checked_add(u64::try_from(slice.skipped).assured("skip fits u64"))
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        for chunk in structures[slice.skipped..].chunks(STATE_TABLE_FILTER_CHUNK_ROWS) {
            let matched = match branch_matches {
                Some(true) => (0..chunk.len()).collect(),
                _ => {
                    evaluate_window_accumulators_chunk(
                        executor,
                        slice.where_filter,
                        slice.branch,
                        chunk,
                    )
                    .await?
                }
            };
            for idx in matched {
                let structure = &chunk[idx];
                let row = StructureRow {
                    index: structure.index,
                    kind: structure.kind,
                    count: structure.count,
                };
                if !self.try_admit_structure_row(slice.branch, row)? {
                    *full = true;
                    return Ok(());
                }
                if self.record_examined_offset(examined, idx)? {
                    *full = true;
                    return Ok(());
                }
            }
            examined = examined
                .checked_add(u64::try_from(chunk.len()).assured("chunk len fits u64"))
                .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        }
        Ok(())
    }

    fn record_examined_offset(&mut self, examined: u64, idx: usize) -> ReadResult<bool> {
        let row_offset = examined
            .checked_add(u64::try_from(idx).assured("chunk index fits u64"))
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        self.examined_offsets.push(row_offset);
        Ok(self.rows_left == 0)
    }
}

struct FilteredBranchSlice<'a> {
    branch: &'a Option<BranchKey>,
    branch_start: u64,
    skipped: usize,
    where_filter: &'a ProcessorStateTableFilter,
}

async fn eval_branch_invariant(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: &Option<BranchKey>,
) -> ReadResult<Option<bool>> {
    if !where_filter.filter.is_branch_only_invariant() {
        return Ok(None);
    }
    let matches = where_filter
        .filter
        .matches_branch(
            executor,
            where_filter.partition,
            branch.as_ref(),
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)?;
    Ok(Some(matches))
}

async fn evaluate_keys_chunk(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: &Option<BranchKey>,
    fields: &[FieldRef],
    chunk: &[PublishedDeduplicatorKey],
) -> ReadResult<Vec<usize>> {
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch.as_ref(), chunk.len())
        .map_err(map_processor_filter_error)?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let column = if col_idx < fields.len() {
            let array = named_key_column(
                fields[col_idx].data_type(),
                chunk.iter().map(|row| &row.key.parts()[col_idx]),
                chunk.len(),
            )
            .change_context(ProcessorStatePageError::Columns)?;
            typed_array_from_arrow(array).map_err(map_processor_filter_error)?
        } else if col_idx == fields.len() {
            typed_array_from_arrow(timestamp_column(chunk.iter().map(|row| row.seen_at)))
                .map_err(map_processor_filter_error)?
        } else {
            return Err(Report::new(ProcessorStatePageError::Filter));
        };
        state_columns.push(column);
    }
    where_filter
        .filter
        .evaluate_chunk(
            executor,
            where_filter.partition,
            ChunkColumns {
                branch: branch_columns,
                state: state_columns,
                ordering_key: Vec::new(),
            },
            chunk.len(),
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)
}

async fn evaluate_window_rows_chunk(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: &Option<BranchKey>,
    input_cols: usize,
    chunk: &[crate::runtime::window_state::WindowEntrySnapshot],
) -> ReadResult<Vec<usize>> {
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch.as_ref(), chunk.len())
        .map_err(map_processor_filter_error)?;
    let record_refs: Vec<&crate::runtime::RuntimeRow> =
        chunk.iter().map(|entry| &entry.record).collect();
    let arg_refs: Vec<&crate::runtime::RuntimeRow> =
        chunk.iter().map(|entry| &entry.arguments).collect();
    let seq_col = input_cols;
    let received_col = input_cols
        .checked_add(1)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
    let first_arg_col = input_cols
        .checked_add(2)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let column = if col_idx < input_cols {
            project_runtime_rows_column(&record_refs, col_idx)
                .map_err(map_processor_filter_error)?
        } else if col_idx == seq_col {
            nervix_vm::TypedArray::UInt64(arrow_array::UInt64Array::from_iter_values(
                chunk.iter().map(|entry| entry.sequence),
            ))
        } else if col_idx == received_col {
            typed_array_from_arrow(timestamp_column(chunk.iter().map(|entry| entry.timestamp)))
                .map_err(map_processor_filter_error)?
        } else {
            let arg_idx = col_idx
                .checked_sub(first_arg_col)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
            project_runtime_rows_column(&arg_refs, arg_idx).map_err(map_processor_filter_error)?
        };
        state_columns.push(column);
    }
    where_filter
        .filter
        .evaluate_chunk(
            executor,
            where_filter.partition,
            ChunkColumns {
                branch: branch_columns,
                state: state_columns,
                ordering_key: Vec::new(),
            },
            chunk.len(),
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)
}

async fn evaluate_window_header_chunk(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: &Option<BranchKey>,
    chunk: &[HeaderRow],
) -> ReadResult<Vec<usize>> {
    use arrow_array::UInt64Array;
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch.as_ref(), chunk.len())
        .map_err(map_processor_filter_error)?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let array: arrow_array::ArrayRef = match col_idx {
            0 => StdArc::new(UInt64Array::from_iter_values(
                chunk.iter().map(|row| row.revision),
            )),
            1 => StdArc::new(UInt64Array::from_iter_values(
                chunk.iter().map(|row| row.rows),
            )),
            2 => StdArc::new(UInt64Array::from_iter(chunk.iter().map(|row| row.first))),
            3 => StdArc::new(UInt64Array::from_iter_values(
                chunk.iter().map(|row| row.next),
            )),
            4 => StdArc::new(UInt64Array::from_iter(
                chunk.iter().map(|row| row.incarnation),
            )),
            5 => StdArc::new(
                TimestampNanosecondArray::from_iter(
                    chunk.iter().map(|row| row.due.map(Timestamp::unix_nanos)),
                )
                .with_timezone("+00:00"),
            ),
            6 => StdArc::new(UInt64Array::from_iter_values(
                chunk.iter().map(|row| row.bytes),
            )),
            _ => return Err(Report::new(ProcessorStatePageError::Filter)),
        };
        state_columns.push(typed_array_from_arrow(array).map_err(map_processor_filter_error)?);
    }
    where_filter
        .filter
        .evaluate_chunk(
            executor,
            where_filter.partition,
            ChunkColumns {
                branch: branch_columns,
                state: state_columns,
                ordering_key: Vec::new(),
            },
            chunk.len(),
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)
}

async fn evaluate_window_accumulators_chunk(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: &Option<BranchKey>,
    chunk: &[StructureRow],
) -> ReadResult<Vec<usize>> {
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch.as_ref(), chunk.len())
        .map_err(map_processor_filter_error)?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let array: arrow_array::ArrayRef = match col_idx {
            0 => StdArc::new(UInt32Array::from_iter_values(
                chunk.iter().map(|row| row.index),
            )),
            1 => {
                let mut builder = StringBuilder::new();
                for row in chunk {
                    builder.append_value(row.kind.as_ref());
                }
                StdArc::new(builder.finish())
            }
            2 => StdArc::new(arrow_array::UInt64Array::from_iter_values(
                chunk.iter().map(|row| row.count),
            )),
            _ => return Err(Report::new(ProcessorStatePageError::Filter)),
        };
        state_columns.push(typed_array_from_arrow(array).map_err(map_processor_filter_error)?);
    }
    where_filter
        .filter
        .evaluate_chunk(
            executor,
            where_filter.partition,
            ChunkColumns {
                branch: branch_columns,
                state: state_columns,
                ordering_key: Vec::new(),
            },
            chunk.len(),
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)
}

/// One counted branch's rows, waiting for every selected branch to be counted before any is
/// admitted into the page.
enum CountedRows<'a> {
    Keys {
        branch: &'a Option<BranchKey>,
        keys: &'a [PublishedDeduplicatorKey],
        skipped: usize,
    },
    Window {
        branch: &'a Option<BranchKey>,
        snapshot: &'a WindowProcessorStateSnapshot,
        skipped: usize,
    },
    WindowHeader {
        branch: &'a Option<BranchKey>,
        header: HeaderRow,
        skipped: usize,
    },
    WindowAccumulators {
        branch: &'a Option<BranchKey>,
        structures: Vec<StructureRow>,
        skipped: usize,
    },
}
