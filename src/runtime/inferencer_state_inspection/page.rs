//! Layer: data plane.
//! Owns: paging of one `state` row per branch, complete selected counts and the exact
//! immutable-cut fingerprint.
//! Depends on: admitted native publications, validated state plans and Arrow column builders.
//! Must not know: Models, Plexus, transport, Row frames or rendering.

use columns::{HeaderCapacity, StateCapacity};

use super::{super::processor_state_inspection::memory::slots, *};

/// What every selected branch read of its state before the page retains any publication.
pub(super) struct CapturedBranches {
    /// Every selected branch with a publication, in canonical key order.
    pub(super) branches: Vec<CapturedBranch>,
    /// The keys a repartitioning read asked for, with the inherited origin of each.
    pub(super) catalog: nervix_models::StateInspectionKeyCatalog,
}

struct Page {
    memory: Reservation,
    start: u64,
    skip: u64,
    rows_left: usize,
    bytes_left: u64,
    returned: u64,
    previous: Option<BranchKeyFingerprint>,
    counts: StateInspectionCounts,
    /// Whether each selected branch returns its record, in the branches' order.
    planned: Vec<bool>,
    /// The `state` rows the page returns.
    state_rows: usize,
    headers: HeaderCapacity,
    /// What retaining one branch's publication takes while the page copies its record.
    retained_bytes: u64,
    /// The charge reused for the one branch publication held while its record is copied.
    retained: u64,
    reply: PageReply,
    /// The bytes set aside so far for the bodies of a reply to another node.
    bodies: u64,
}

/// One page of the selected branches' records. It counts every branch in `captured` and admits
/// one `state` row per branch, past those a resumed page skips, while its bounds and the bulk
/// memory left can hold each; every row after its first is optional. `retain` then reads again,
/// with its publication, each branch whose record the page returns, in order, or `None` for one
/// whose publication went away, and the page copies the branch's record from that publication
/// before it retains the next.
pub(super) fn build(
    captured: CapturedBranches,
    retain: impl FnMut(&CapturedBranch) -> ReadResult<Option<RetainedBranch>>,
    plan: &InferencerStatePlan,
    after: Option<(Option<BranchKeyFingerprint>, u64)>,
    bounds: ProcessorStatePageBounds,
    memory: Reservation,
    cancellation: &Cancellation,
) -> ReadResult<ProcessorStatePage> {
    let mut page = Page::new(plan, captured.branches.len(), after, bounds, memory)?;
    for branch in &captured.branches {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        page.count(branch, plan, cancellation)?;
    }
    page.check_position(after)?;
    page.finish(captured, retain, plan, cancellation)
}

impl Page {
    fn new(
        plan: &InferencerStatePlan,
        branches: usize,
        after: Option<(Option<BranchKeyFingerprint>, u64)>,
        bounds: ProcessorStatePageBounds,
        mut memory: Reservation,
    ) -> ReadResult<Self> {
        let headers = HeaderCapacity::default();
        let mut fixed = 0;
        for bytes in [
            slots::<bool>(branches)?,
            slots::<columns::State>(1)?,
            slots::<ProcessorStateSectionColumns>(2)?,
            headers.allocation()?,
            StateCapacity::objects(plan)?,
        ] {
            fixed = checked_add(fixed, bytes)?;
        }
        reserve(&mut memory, fixed)?;
        // A retained publication can outlive the owning task's next replacement. A page charges
        // its complete native payload and shape footprint before retaining that handle.
        let retained_bytes = plan
            .snapshot_bytes()
            .change_context(ProcessorStatePageError::Admission)?;
        let start = match after {
            Some((_, offset)) => offset,
            None => 0,
        };
        let mut page = Self {
            memory,
            start,
            skip: start,
            rows_left: bounds.rows,
            bytes_left: bounds.bytes,
            returned: 0,
            previous: None,
            counts: StateInspectionCounts {
                resident_memory: Some(nervix_models::ResidentStateMemory::default()),
                ..StateInspectionCounts::default()
            },
            planned: Vec::with_capacity(branches),
            state_rows: 0,
            headers,
            retained_bytes,
            retained: 0,
            reply: bounds.reply,
            bodies: 0,
        };
        if let PageReply::Remote { descriptor, .. } = bounds.reply {
            reserve(&mut page.memory, descriptor)?;
        }
        Ok(page)
    }

    /// Counts one selected `branch` into the complete counts and plans whether the page returns its
    /// record.
    fn count(
        &mut self,
        branch: &CapturedBranch,
        plan: &InferencerStatePlan,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        let fingerprint = branch.key.as_ref().map(BranchKey::fingerprint);
        self.counts.branches = checked_add(self.counts.branches, u64::from(fingerprint.is_some()))?;
        self.counts.rows = checked_add(self.counts.rows, 1)?;
        self.counts.bytes = checked_add(self.counts.bytes, plan.bytes_per_branch)?;
        self.counts.resident_memory = Some(nervix_models::ResidentStateMemory {
            private_bytes: self.counts.bytes,
            shared_input_bytes: 0,
        });
        // A resumed page skips the rows its continuation already returned; the last skipped row
        // names the branch the continuation ended on.
        let returned = if self.skip > 0 {
            if self.skip == 1 {
                self.previous = fingerprint;
            }
            self.skip = self
                .skip
                .checked_sub(1)
                .verified("the remaining offset is positive here");
            false
        } else {
            self.admit(plan, branch)?
        };
        assert!(self.planned.len() < self.planned.capacity());
        self.planned.push(returned);
        Ok(())
    }

    /// Admits `branch`'s `state` row, if the page's bounds and the bulk memory left can hold it now.
    /// The row also retains the branch's publication while the page copies its record and, for
    /// another node, sets aside the body of its header row.
    fn admit(&mut self, plan: &InferencerStatePlan, branch: &CapturedBranch) -> ReadResult<bool> {
        if self.rows_left == 0 {
            return Ok(false);
        }
        let rows = self.state_rows;
        let next = rows
            .checked_add(1)
            .assured("the page's row limit bounds its rows");
        let before = StateCapacity::new(plan, rows);
        let after = StateCapacity::new(plan, next);
        let bytes = after
            .body()?
            .checked_sub(before.body()?)
            .assured("one more row grows the body");
        if bytes > self.bytes_left {
            self.rows_left = 0;
            return Ok(false);
        }
        let values = after
            .buffers()?
            .checked_sub(before.buffers()?)
            .assured("one more row grows its buffers");
        let headers = self.headers.with_branch(branch)?;
        let header = headers
            .buffers()?
            .checked_sub(self.headers.buffers()?)
            .assured("an added header grows its buffers");
        let runs = slots::<ProcessorStateRun>(2)?;
        let working = checked_add(checked_add(values, header)?, runs)?;
        // The copy loop releases each publication before borrowing the next one.
        let retained = if self.returned == 0 {
            self.retained_bytes
        } else {
            0
        };
        let body = self.row_body_bytes(bytes, branch, rows == 0)?;
        let bodies = checked_add(self.bodies, body)?;
        if self.returned != 0 && !self.reply.optional_bodies_fit(bodies) {
            self.rows_left = 0;
            return Ok(false);
        }
        let charge = checked_add(checked_add(working, retained)?, body)?;
        let target = checked_add(self.memory.bytes(), charge)?;
        // The page's first row is required: a share without room for it runs the read again
        // within a larger one. Every later row joins only while the share has room for it now.
        if self.returned == 0 {
            self.memory
                .grow_to(target)
                .change_context(ProcessorStatePageError::Admission)?;
        } else if self.memory.try_grow_to(target).is_err() {
            self.rows_left = 0;
            return Ok(false);
        }
        self.bytes_left = self
            .bytes_left
            .checked_sub(bytes)
            .verified("the row fits the page budget");
        self.rows_left = self
            .rows_left
            .checked_sub(1)
            .verified("a full page returned above");
        self.returned = checked_add(self.returned, 1)?;
        self.state_rows = next;
        self.headers = headers;
        self.retained = checked_add(self.retained, retained)?;
        self.bodies = bodies;
        Ok(true)
    }

    /// The bytes a branch's row and its header row add to the bodies of a reply to another node:
    /// the first `state` row and the first header row also frame their sections.
    fn row_body_bytes(
        &self,
        state_bytes: u64,
        branch: &CapturedBranch,
        first_state_row: bool,
    ) -> ReadResult<u64> {
        let PageReply::Remote { framing, .. } = self.reply else {
            return Ok(0);
        };
        let mut body = checked_add(state_bytes, columns::Headers::row_bytes(branch))?;
        if first_state_row {
            body = checked_add(body, framing)?;
        }
        if self.returned == 0 {
            body = checked_add(body, framing)?;
        }
        Ok(body)
    }

    /// Refuses a resumed page whose position does not belong to the counted branches.
    fn check_position(&self, after: Option<(Option<BranchKeyFingerprint>, u64)>) -> ReadResult<()> {
        if self.start > self.counts.rows || after.is_some_and(|(key, _)| key != self.previous) {
            return Err(Report::new(ProcessorStatePageError::Position));
        }
        Ok(())
    }

    /// The page, in the branches' order: every branch's identity in its fingerprint and, for each
    /// branch it returns the record of, that record and the branch's header, copied from the
    /// publication `retain` reads again for it. A branch whose publication went away since it was
    /// counted ends the page before it.
    fn finish(
        self,
        captured: CapturedBranches,
        mut retain: impl FnMut(&CapturedBranch) -> ReadResult<Option<RetainedBranch>>,
        plan: &InferencerStatePlan,
        cancellation: &Cancellation,
    ) -> ReadResult<ProcessorStatePage> {
        let CapturedBranches { branches, catalog } = captured;
        let mut digest = nervix_crypto::digest::Sha256::new();
        digest.update(b"nervix/state-inspection/inference-publications");
        let mut generation = 0_u64;
        let mut headers = columns::Headers::new(self.headers);
        let capacity = StateCapacity::new(plan, self.state_rows);
        let mut state = columns::State::new(capacity)?;
        let returned = usize::try_from(self.returned).assured("a page's row limit fits usize");
        let run_capacity = returned
            .checked_add(self.headers.rows)
            .assured("the admitted runs fit usize");
        let mut runs = Vec::with_capacity(run_capacity);
        let mut filled = 0_u64;
        let mut last = None;
        let mut ended = false;
        for (branch, planned) in branches.iter().zip(&self.planned) {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let fingerprint = branch.key.as_ref().map(BranchKey::fingerprint);
            let mut publication = None;
            if *planned && !ended {
                match retain(branch)? {
                    Some(retained) => publication = Some(retained),
                    None => ended = true,
                }
            }
            // A branch the page returns the record of is named by the cut it copies it from.
            let identity = match &publication {
                Some(retained) => &retained.branch,
                None => branch,
            };
            match fingerprint {
                Some(key) => {
                    digest.update(&[1]);
                    digest.update(key.fingerprint());
                }
                None => digest.update(&[0]),
            }
            digest.update(&identity.registration);
            digest.update(&identity.revision.to_be_bytes());
            generation = generation.max(identity.revision);
            let Some(retained) = publication else {
                continue;
            };
            state.append(retained.value()?, plan, cancellation)?;
            extend_runs(&mut runs, ProcessorStateSection::State, &branch.key);
            filled = checked_add(filled, 1)?;
            headers.append(&retained, plan.bytes_per_branch)?;
            last = fingerprint;
        }
        self.order_header_runs(&branches, filled, &mut runs);
        assert_eq!(
            runs.capacity(),
            run_capacity,
            "the declared run allocation did not grow"
        );
        // Every returned branch's record is copied, so the page retains no publication any more.
        let (publications_charge, memory) = self
            .memory
            .split(self.retained)
            .change_context(ProcessorStatePageError::Admission)?;
        drop(publications_charge);
        let total = u64::try_from(branches.len()).assured("an admitted branch count fits u64");
        let sections = vec![
            headers.finish(total, self.headers)?,
            state.finish(total, capacity)?,
        ];
        let offset = checked_add(self.start, filled)?;
        let (reservation, reply) = match self.reply {
            PageReply::Local => (memory, None),
            PageReply::Remote {
                descriptor,
                framing,
                ..
            } => {
                let (descriptor, rest) = memory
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
            partition_catalog: catalog,
            fingerprint: digest.finish(),
            generation,
            counts: self.counts,
            offset,
            last_branch: last,
            more: offset < self.counts.rows,
            examined_offsets: Vec::new(),
            runs,
            sections,
            memory: Some(ProcessorStatePageMemory {
                _reservation: reservation,
                _windows: Vec::new(),
                reply,
            }),
        })
    }

    /// Header runs precede the `state` runs. Append the headers for the copied prefix and move
    /// them to the front in place, using the one admitted run allocation.
    fn order_header_runs(
        &self,
        branches: &[CapturedBranch],
        mut rows_left: u64,
        runs: &mut Vec<ProcessorStateRun>,
    ) {
        let state_runs = runs.len();
        for (branch, planned) in branches.iter().zip(&self.planned) {
            if rows_left == 0 {
                break;
            }
            if *planned {
                extend_runs(runs, ProcessorStateSection::Header, &branch.key);
                rows_left = rows_left
                    .checked_sub(1)
                    .assured("each copied branch supplied its planned row");
            }
        }
        runs.rotate_left(state_runs);
    }
}

/// Parameters for reading one named table (`header` or `state`) of an inferencer unit.
pub(super) struct InferencerTableRequest<'a> {
    pub(super) captured: CapturedBranches,
    pub(super) plan: &'a InferencerStatePlan,
    pub(super) table: ProcessorStateSection,
    pub(super) after: Option<(Option<BranchKeyFingerprint>, u64)>,
    pub(super) bounds: ProcessorStatePageBounds,
    pub(super) memory: Reservation,
}

/// Unfiltered single-table read (`header` or `state`) of an inferencer unit.
pub(super) fn build_table(
    request: InferencerTableRequest<'_>,
    retain: impl FnMut(&CapturedBranch) -> ReadResult<Option<RetainedBranch>>,
    cancellation: &Cancellation,
) -> ReadResult<ProcessorStatePage> {
    let InferencerTableRequest {
        captured,
        plan,
        table,
        after,
        bounds,
        mut memory,
    } = request;
    let total_branches = captured.branches.len();
    let total_rows = u64::try_from(total_branches).assured("an admitted branch count fits u64");
    let start = match after {
        Some((_, offset)) => offset,
        None => 0,
    };
    if let PageReply::Remote { descriptor, .. } = bounds.reply {
        reserve(&mut memory, descriptor)?;
    }
    let retained_bytes = plan
        .snapshot_bytes()
        .change_context(ProcessorStatePageError::Admission)?;
    let mut counts = StateInspectionCounts {
        resident_memory: Some(nervix_models::ResidentStateMemory::default()),
        ..StateInspectionCounts::default()
    };
    let mut previous = None;
    for (idx, branch) in captured.branches.iter().enumerate() {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        let fp = branch.key.as_ref().map(BranchKey::fingerprint);
        counts.branches = checked_add(counts.branches, u64::from(fp.is_some()))?;
        counts.rows = checked_add(counts.rows, 1)?;
        counts.bytes = checked_add(counts.bytes, plan.bytes_per_branch)?;
        counts.resident_memory = Some(nervix_models::ResidentStateMemory {
            private_bytes: counts.bytes,
            shared_input_bytes: 0,
        });
        let next_idx = u64::try_from(idx + 1).assured("branch index fits u64");
        if next_idx == start {
            previous = fp;
        }
    }
    if start > counts.rows || after.is_some_and(|(key, _)| key != previous) {
        return Err(Report::new(ProcessorStatePageError::Position));
    }
    let skip_branches = usize::try_from(start).assured("start within branch count fits usize");
    let ctx = InferencerTableContext {
        captured,
        plan,
        counts,
        start,
        skip_branches,
        total_rows,
        retained_bytes,
        bounds,
        memory,
    };
    match table {
        ProcessorStateSection::Header => build_header_table(ctx, retain),
        ProcessorStateSection::State => build_state_table(ctx, retain, cancellation),
        _ => Err(Report::new(ProcessorStatePageError::Columns)),
    }
}

struct InferencerTableContext<'a> {
    captured: CapturedBranches,
    plan: &'a InferencerStatePlan,
    counts: StateInspectionCounts,
    start: u64,
    skip_branches: usize,
    total_rows: u64,
    retained_bytes: u64,
    bounds: ProcessorStatePageBounds,
    memory: Reservation,
}

struct InferencerRowAdmission {
    reply: PageReply,
    bodies: u64,
    rows_left: usize,
    bytes_left: u64,
    retained_charge: u64,
}

impl InferencerRowAdmission {
    fn new(bounds: ProcessorStatePageBounds) -> Self {
        Self {
            reply: bounds.reply,
            bodies: 0,
            rows_left: bounds.rows,
            bytes_left: bounds.bytes,
            retained_charge: 0,
        }
    }

    fn admit_row(
        &mut self,
        memory: &mut Reservation,
        first_row: bool,
        row_bytes: u64,
        delta_buf: u64,
        retain_delta: u64,
    ) -> ReadResult<bool> {
        if self.rows_left == 0 || row_bytes > self.bytes_left {
            return Ok(false);
        }
        let run_bytes = slots::<ProcessorStateRun>(1)?;
        let body_delta = match self.reply {
            PageReply::Local => 0,
            PageReply::Remote { framing, .. } if first_row => checked_add(row_bytes, framing)?,
            PageReply::Remote { .. } => row_bytes,
        };
        let next_bodies = checked_add(self.bodies, body_delta)?;
        if !first_row && !self.reply.optional_bodies_fit(next_bodies) {
            return Ok(false);
        }
        let charge = checked_add(
            checked_add(checked_add(delta_buf, run_bytes)?, retain_delta)?,
            body_delta,
        )?;
        let target = checked_add(memory.bytes(), charge)?;
        if first_row {
            memory
                .grow_to(target)
                .change_context(ProcessorStatePageError::Admission)?;
        } else if memory.try_grow_to(target).is_err() {
            return Ok(false);
        }
        self.bodies = next_bodies;
        self.retained_charge = checked_add(self.retained_charge, retain_delta)?;
        self.rows_left -= 1;
        self.bytes_left -= row_bytes;
        Ok(true)
    }
}

fn try_admit_header_branch(
    admission: &mut InferencerRowAdmission,
    memory: &mut Reservation,
    header_cap: &mut HeaderCapacity,
    branch: &CapturedBranch,
    first_row: bool,
    retain_delta: u64,
) -> ReadResult<bool> {
    let row_bytes = columns::Headers::row_bytes(branch);
    let next_cap = header_cap.with_branch(branch)?;
    let delta_buf = next_cap
        .buffers()?
        .checked_sub(header_cap.buffers()?)
        .assured("header buffers grow monotonically");
    if !admission.admit_row(memory, first_row, row_bytes, delta_buf, retain_delta)? {
        return Ok(false);
    }
    *header_cap = next_cap;
    Ok(true)
}

/// Admits one more `state` row after `current_rows`: its values in the section's buffers and,
/// for a filtered read, `copied`, the record it holds until it builds those buffers.
fn try_admit_state_row(
    admission: &mut InferencerRowAdmission,
    memory: &mut Reservation,
    plan: &InferencerStatePlan,
    current_rows: usize,
    copied: u64,
    retain_delta: u64,
) -> ReadResult<bool> {
    let next = current_rows
        .checked_add(1)
        .assured("the page's row limit bounds its rows");
    let before = StateCapacity::new(plan, current_rows);
    let after = StateCapacity::new(plan, next);
    let row_bytes = after
        .body()?
        .checked_sub(before.body()?)
        .assured("one more row grows the body");
    let values = after
        .buffers()?
        .checked_sub(before.buffers()?)
        .assured("one more row grows its buffers");
    let delta_buf = checked_add(values, copied)?;
    admission.admit_row(
        memory,
        current_rows == 0,
        row_bytes,
        delta_buf,
        retain_delta,
    )
}

/// The fixed objects of one `state` section: its builder and its columns.
fn state_section_objects(plan: &InferencerStatePlan) -> ReadResult<u64> {
    checked_add(StateCapacity::objects(plan)?, slots::<columns::State>(1)?)
}

/// Copies `generation`'s record, every field's values in the plan's order, so a filtered read can
/// release the branch's publication before it evaluates the record.
fn copy_record(
    generation: &InferencerGeneration,
    plan: &InferencerStatePlan,
) -> ReadResult<Vec<f32>> {
    let mut elements = 0_usize;
    for binding in &plan.bindings {
        elements = elements
            .checked_add(binding.elements)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
    }
    let mut record = Vec::with_capacity(elements);
    for (index, binding) in plan.bindings.iter().enumerate() {
        record.extend_from_slice(columns::State::field(generation, index, binding)?);
    }
    Ok(record)
}

/// The values of field `index` in a record [`copy_record`] copied.
fn record_field<'a>(
    plan: &InferencerStatePlan,
    record: &'a [f32],
    index: usize,
) -> ReadResult<&'a [f32]> {
    let mut rest = record;
    for (position, binding) in plan.bindings.iter().enumerate() {
        let Some((field, next)) = rest.split_at_checked(binding.elements) else {
            return Err(Report::new(ProcessorStatePageError::Filter));
        };
        if position == index {
            return Ok(field);
        }
        rest = next;
    }
    Err(Report::new(ProcessorStatePageError::Filter))
}

fn build_header_table(
    ctx: InferencerTableContext<'_>,
    mut retain: impl FnMut(&CapturedBranch) -> ReadResult<Option<RetainedBranch>>,
) -> ReadResult<ProcessorStatePage> {
    let InferencerTableContext {
        captured,
        plan,
        counts,
        start,
        skip_branches,
        total_rows,
        retained_bytes,
        bounds,
        mut memory,
    } = ctx;
    let mut header_cap = HeaderCapacity::default();
    let mut admission = InferencerRowAdmission::new(bounds);
    let mut planned_count = 0_usize;
    reserve(&mut memory, header_cap.allocation()?)?;
    for branch in captured.branches.iter().skip(skip_branches) {
        let retain_delta = if planned_count == 0 {
            retained_bytes
        } else {
            0
        };
        if !try_admit_header_branch(
            &mut admission,
            &mut memory,
            &mut header_cap,
            branch,
            planned_count == 0,
            retain_delta,
        )? {
            break;
        }
        planned_count += 1;
    }
    let mut digest = nervix_crypto::digest::Sha256::new();
    digest.update(b"nervix/state-inspection/inference-publications");
    let mut generation = 0_u64;
    let mut headers = columns::Headers::new(header_cap);
    let mut runs = Vec::with_capacity(planned_count);
    let mut filled = 0_u64;
    let mut last = None;
    let mut ended = false;
    for (idx, branch) in captured.branches.iter().enumerate() {
        let fp = branch.key.as_ref().map(BranchKey::fingerprint);
        let wants = idx >= skip_branches && idx < skip_branches + planned_count && !ended;
        let publication = if wants {
            match retain(branch)? {
                Some(retained) => Some(retained),
                None => {
                    ended = true;
                    None
                }
            }
        } else {
            None
        };
        let identity = match &publication {
            Some(retained) => &retained.branch,
            None => branch,
        };
        digest_inferencer_branch(&mut digest, fp, identity, &mut generation);
        if let Some(retained) = publication {
            headers.append(&retained, plan.bytes_per_branch)?;
            extend_runs(&mut runs, ProcessorStateSection::Header, &branch.key);
            filled = checked_add(filled, 1)?;
            last = fp;
        }
    }
    let (pub_charge, memory) = memory
        .split(admission.retained_charge)
        .change_context(ProcessorStatePageError::Admission)?;
    drop(pub_charge);
    let section = headers.finish(total_rows, header_cap)?;
    let offset = checked_add(start, filled)?;
    SingleSectionPage {
        catalog: captured.catalog,
        fingerprint: digest.finish(),
        generation,
        counts,
        offset,
        last_branch: last,
        examined_offsets: Vec::new(),
        runs,
        section,
        memory,
        reply: bounds.reply,
        bodies: admission.bodies,
    }
    .finish()
}

/// The `state` table: one row per returned branch, one column per field of the state schema.
fn build_state_table(
    ctx: InferencerTableContext<'_>,
    mut retain: impl FnMut(&CapturedBranch) -> ReadResult<Option<RetainedBranch>>,
    cancellation: &Cancellation,
) -> ReadResult<ProcessorStatePage> {
    let InferencerTableContext {
        captured,
        plan,
        counts,
        start,
        skip_branches,
        total_rows,
        retained_bytes,
        bounds,
        mut memory,
    } = ctx;
    reserve(&mut memory, state_section_objects(plan)?)?;
    let mut admission = InferencerRowAdmission::new(bounds);
    let mut rows = 0_usize;
    for _branch in captured.branches.iter().skip(skip_branches) {
        let retain_delta = if rows == 0 { retained_bytes } else { 0 };
        if !try_admit_state_row(&mut admission, &mut memory, plan, rows, 0, retain_delta)? {
            break;
        }
        rows = rows
            .checked_add(1)
            .assured("the page's row limit bounds its rows");
    }
    let capacity = StateCapacity::new(plan, rows);
    let mut state = columns::State::new(capacity)?;
    let mut digest = nervix_crypto::digest::Sha256::new();
    digest.update(b"nervix/state-inspection/inference-publications");
    let mut generation = 0_u64;
    let mut runs = Vec::with_capacity(rows);
    let mut filled = 0_u64;
    let mut last = None;
    let mut ended = false;
    for (idx, branch) in captured.branches.iter().enumerate() {
        let fp = branch.key.as_ref().map(BranchKey::fingerprint);
        let wants = idx >= skip_branches && idx < skip_branches + rows && !ended;
        let publication = if wants {
            match retain(branch)? {
                Some(retained) => Some(retained),
                None => {
                    ended = true;
                    None
                }
            }
        } else {
            None
        };
        let identity = match &publication {
            Some(retained) => &retained.branch,
            None => branch,
        };
        digest_inferencer_branch(&mut digest, fp, identity, &mut generation);
        if let Some(retained) = publication {
            state.append(retained.value()?, plan, cancellation)?;
            extend_runs(&mut runs, ProcessorStateSection::State, &branch.key);
            filled = checked_add(filled, 1)?;
            last = fp;
        }
    }
    let (pub_charge, memory) = memory
        .split(admission.retained_charge)
        .change_context(ProcessorStatePageError::Admission)?;
    drop(pub_charge);
    let section = state.finish(total_rows, capacity)?;
    let offset = checked_add(start, filled)?;
    SingleSectionPage {
        catalog: captured.catalog,
        fingerprint: digest.finish(),
        generation,
        counts,
        offset,
        last_branch: last,
        examined_offsets: Vec::new(),
        runs,
        section,
        memory,
        reply: bounds.reply,
        bodies: admission.bodies,
    }
    .finish()
}

/// Filtered single-table read (`header` or `state`) of an inferencer unit.
pub(super) async fn build_filtered_table(
    executor: &Executor,
    request: InferencerTableRequest<'_>,
    retain: impl FnMut(&CapturedBranch) -> ReadResult<Option<RetainedBranch>>,
    where_filter: &ProcessorStateTableFilter,
) -> ReadResult<ProcessorStatePage> {
    let InferencerTableRequest {
        captured,
        plan,
        table,
        after,
        bounds,
        mut memory,
    } = request;
    let total_rows =
        u64::try_from(captured.branches.len()).assured("an admitted branch count fits u64");
    let start = match after {
        Some((_, offset)) => offset,
        None => 0,
    };
    if let PageReply::Remote { descriptor, .. } = bounds.reply {
        reserve(&mut memory, descriptor)?;
    }
    let retained_bytes = plan
        .snapshot_bytes()
        .change_context(ProcessorStatePageError::Admission)?;
    let mut counts = StateInspectionCounts {
        resident_memory: Some(nervix_models::ResidentStateMemory::default()),
        ..StateInspectionCounts::default()
    };
    let mut previous = None;
    for (idx, branch) in captured.branches.iter().enumerate() {
        let fp = branch.key.as_ref().map(BranchKey::fingerprint);
        counts.branches = checked_add(counts.branches, u64::from(fp.is_some()))?;
        counts.rows = checked_add(counts.rows, 1)?;
        counts.bytes = checked_add(counts.bytes, plan.bytes_per_branch)?;
        counts.resident_memory = Some(nervix_models::ResidentStateMemory {
            private_bytes: counts.bytes,
            shared_input_bytes: 0,
        });
        let next_idx = u64::try_from(idx + 1).assured("branch index fits u64");
        if next_idx == start {
            previous = fp;
        }
    }
    if start > counts.rows || after.is_some_and(|(key, _)| key != previous) {
        return Err(Report::new(ProcessorStatePageError::Position));
    }
    let skip_branches = usize::try_from(start).assured("start within branch count fits usize");
    let ctx = InferencerTableContext {
        captured,
        plan,
        counts,
        start,
        skip_branches,
        total_rows,
        retained_bytes,
        bounds,
        memory,
    };
    match table {
        ProcessorStateSection::Header => {
            build_filtered_header_table(executor, ctx, retain, where_filter).await
        }
        ProcessorStateSection::State => {
            build_filtered_state_table(executor, ctx, retain, where_filter).await
        }
        _ => Err(Report::new(ProcessorStatePageError::Columns)),
    }
}

async fn build_filtered_header_table(
    executor: &Executor,
    ctx: InferencerTableContext<'_>,
    mut retain: impl FnMut(&CapturedBranch) -> ReadResult<Option<RetainedBranch>>,
    where_filter: &ProcessorStateTableFilter,
) -> ReadResult<ProcessorStatePage> {
    let InferencerTableContext {
        captured,
        plan,
        counts,
        start,
        skip_branches,
        total_rows,
        retained_bytes,
        bounds,
        mut memory,
    } = ctx;
    let mut digest = nervix_crypto::digest::Sha256::new();
    digest.update(b"nervix/state-inspection/inference-publications");
    let mut generation = 0_u64;
    let mut runs = Vec::new();
    let mut examined_offsets = Vec::new();
    let mut last = None;
    let mut admission = InferencerRowAdmission::new(bounds);
    let mut full = admission.rows_left == 0;
    let mut header_cap = HeaderCapacity::default();
    reserve(&mut memory, header_cap.allocation()?)?;
    let mut kept: Vec<(CapturedBranch, u64)> = Vec::new();

    for (idx, branch) in captured.branches.iter().enumerate() {
        nervix_primitives::task::consume_budget().await;
        let fp = branch.key.as_ref().map(BranchKey::fingerprint);
        if idx < skip_branches || full {
            digest_inferencer_branch(&mut digest, fp, branch, &mut generation);
            continue;
        }
        let pre_match = eval_inferencer_branch_invariant(executor, where_filter, branch).await?;
        if pre_match == Some(false) {
            digest_inferencer_branch(&mut digest, fp, branch, &mut generation);
            continue;
        }
        let retained_guard = executor
            .reserve(MemoryClass::Bulk, retained_bytes.max(1))
            .await
            .change_context(ProcessorStatePageError::Admission)?;
        let Some(retained) = retain(branch)? else {
            drop(retained_guard);
            digest_inferencer_branch(&mut digest, fp, branch, &mut generation);
            full = true;
            continue;
        };
        digest_inferencer_branch(&mut digest, fp, &retained.branch, &mut generation);
        let incarnation = retained.value()?.incarnation;
        let captured_identity = retained.branch.clone();
        drop(retained);
        drop(retained_guard);

        let matched = match pre_match {
            Some(true) => true,
            _ => {
                evaluate_inferencer_header_row(
                    executor,
                    where_filter,
                    &captured_identity,
                    incarnation,
                    plan.bytes_per_branch,
                )
                .await?
            }
        };
        if !matched {
            continue;
        }
        if !try_admit_header_branch(
            &mut admission,
            &mut memory,
            &mut header_cap,
            &captured_identity,
            kept.is_empty(),
            0,
        )? {
            full = true;
            continue;
        }
        extend_runs(
            &mut runs,
            ProcessorStateSection::Header,
            &captured_identity.key,
        );
        kept.push((captured_identity, incarnation));
        examined_offsets.push(u64::try_from(idx).assured("branch index fits u64"));
        last = fp;
        full = admission.rows_left == 0;
    }
    let mut headers = columns::Headers::new(header_cap);
    for (branch, incarnation) in &kept {
        headers.append_parts(branch, *incarnation, plan.bytes_per_branch);
    }
    let section = headers.finish(total_rows, header_cap)?;
    let offset = filtered_offset(full, counts.rows, &examined_offsets, start)?;
    SingleSectionPage {
        catalog: captured.catalog,
        fingerprint: digest.finish(),
        generation,
        counts,
        offset,
        last_branch: last,
        examined_offsets,
        runs,
        section,
        memory,
        reply: bounds.reply,
        bodies: admission.bodies,
    }
    .finish()
}

/// The `state` rows `where_filter` selects. Each branch's record is copied from its publication
/// before the condition reads it, so the rows the page returns are the values the condition read.
async fn build_filtered_state_table(
    executor: &Executor,
    ctx: InferencerTableContext<'_>,
    mut retain: impl FnMut(&CapturedBranch) -> ReadResult<Option<RetainedBranch>>,
    where_filter: &ProcessorStateTableFilter,
) -> ReadResult<ProcessorStatePage> {
    let InferencerTableContext {
        captured,
        plan,
        counts,
        start,
        skip_branches,
        total_rows,
        retained_bytes,
        bounds,
        mut memory,
    } = ctx;
    reserve(&mut memory, state_section_objects(plan)?)?;
    let copied = StateCapacity::new(plan, 1).body()?;
    let mut digest = nervix_crypto::digest::Sha256::new();
    digest.update(b"nervix/state-inspection/inference-publications");
    let mut generation = 0_u64;
    let mut runs = Vec::new();
    let mut examined_offsets = Vec::new();
    let mut last = None;
    let mut admission = InferencerRowAdmission::new(bounds);
    let mut full = admission.rows_left == 0;
    let mut kept: Vec<Vec<f32>> = Vec::new();

    for (idx, branch) in captured.branches.iter().enumerate() {
        nervix_primitives::task::consume_budget().await;
        let fp = branch.key.as_ref().map(BranchKey::fingerprint);
        if idx < skip_branches || full {
            digest_inferencer_branch(&mut digest, fp, branch, &mut generation);
            continue;
        }
        let pre_match = eval_inferencer_branch_invariant(executor, where_filter, branch).await?;
        if pre_match == Some(false) {
            digest_inferencer_branch(&mut digest, fp, branch, &mut generation);
            continue;
        }
        let retained_guard = executor
            .reserve(MemoryClass::Bulk, retained_bytes.max(1))
            .await
            .change_context(ProcessorStatePageError::Admission)?;
        let Some(retained) = retain(branch)? else {
            drop(retained_guard);
            digest_inferencer_branch(&mut digest, fp, branch, &mut generation);
            full = true;
            continue;
        };
        digest_inferencer_branch(&mut digest, fp, &retained.branch, &mut generation);
        let record = copy_record(retained.value()?, plan)?;
        let key = retained.branch.key.clone();
        drop(retained);
        drop(retained_guard);

        let matched = match pre_match {
            Some(true) => true,
            _ => {
                evaluate_inferencer_state_row(executor, where_filter, key.as_ref(), plan, &record)
                    .await?
            }
        };
        if !matched {
            continue;
        }
        if !try_admit_state_row(&mut admission, &mut memory, plan, kept.len(), copied, 0)? {
            full = true;
            continue;
        }
        extend_runs(&mut runs, ProcessorStateSection::State, &key);
        kept.push(record);
        examined_offsets.push(u64::try_from(idx).assured("branch index fits u64"));
        last = fp;
        full = admission.rows_left == 0;
    }
    let capacity = StateCapacity::new(plan, kept.len());
    let mut state = columns::State::new(capacity)?;
    for record in &kept {
        state.append_record(plan, record);
    }
    drop(kept);
    let section = state.finish(total_rows, capacity)?;
    let offset = filtered_offset(full, counts.rows, &examined_offsets, start)?;
    SingleSectionPage {
        catalog: captured.catalog,
        fingerprint: digest.finish(),
        generation,
        counts,
        offset,
        last_branch: last,
        examined_offsets,
        runs,
        section,
        memory,
        reply: bounds.reply,
        bodies: admission.bodies,
    }
    .finish()
}

async fn eval_inferencer_branch_invariant(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: &CapturedBranch,
) -> ReadResult<Option<bool>> {
    if !where_filter.filter.is_branch_only_invariant() {
        return Ok(None);
    }
    let matched = where_filter
        .filter
        .matches_branch(
            executor,
            where_filter.partition,
            branch.key.as_ref(),
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)?;
    Ok(Some(matched))
}

fn filtered_offset(
    full: bool,
    total_rows: u64,
    examined_offsets: &[u64],
    start: u64,
) -> ReadResult<u64> {
    if !full {
        Ok(total_rows)
    } else if let Some(&last_examined) = examined_offsets.last() {
        checked_add(last_examined, 1)
    } else {
        Ok(start)
    }
}

fn digest_inferencer_branch(
    digest: &mut nervix_crypto::digest::Sha256,
    fingerprint: Option<BranchKeyFingerprint>,
    identity: &CapturedBranch,
    generation: &mut u64,
) {
    match fingerprint {
        Some(key) => {
            digest.update(&[1]);
            digest.update(key.fingerprint());
        }
        None => digest.update(&[0]),
    }
    digest.update(&identity.registration);
    digest.update(&identity.revision.to_be_bytes());
    *generation = (*generation).max(identity.revision);
}

struct SingleSectionPage {
    catalog: nervix_models::StateInspectionKeyCatalog,
    fingerprint: [u8; 32],
    generation: u64,
    counts: StateInspectionCounts,
    offset: u64,
    last_branch: Option<BranchKeyFingerprint>,
    examined_offsets: Vec<u64>,
    runs: Vec<ProcessorStateRun>,
    section: ProcessorStateSectionColumns,
    memory: Reservation,
    reply: PageReply,
    bodies: u64,
}

impl SingleSectionPage {
    fn finish(self) -> ReadResult<ProcessorStatePage> {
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
            partition_catalog: self.catalog,
            fingerprint: self.fingerprint,
            generation: self.generation,
            counts: self.counts,
            offset: self.offset,
            last_branch: self.last_branch,
            more: self.offset < self.counts.rows,
            examined_offsets: self.examined_offsets,
            runs: self.runs,
            sections: vec![self.section],
            memory: Some(ProcessorStatePageMemory {
                _reservation: reservation,
                _windows: Vec::new(),
                reply,
            }),
        })
    }
}

async fn evaluate_inferencer_header_row(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: &CapturedBranch,
    incarnation: u64,
    bytes: u64,
) -> ReadResult<bool> {
    use arrow_array::{ArrayRef, StringArray, UInt64Array};
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch.key.as_ref(), 1)
        .map_err(map_processor_filter_error)?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let array: ArrayRef = match col_idx {
            0 => StdArc::new(StringArray::from(vec![
                branch.key.as_ref().map(|k| k.fingerprint().to_string()),
            ])),
            1 => StdArc::new(UInt64Array::from(vec![incarnation])),
            2 => StdArc::new(UInt64Array::from(vec![branch.revision])),
            3 => StdArc::new(UInt64Array::from(vec![branch.persisted])),
            4 => StdArc::new(UInt64Array::from(vec![bytes])),
            5 => StdArc::new(UInt64Array::from(vec![branch.confirmed])),
            6 => StdArc::new(UInt64Array::from(vec![branch.replicas])),
            7 => StdArc::new(StringArray::from(vec![branch.stage().as_ref()])),
            _ => return Err(Report::new(ProcessorStatePageError::Filter)),
        };
        state_columns.push(typed_array_from_arrow(array).map_err(map_processor_filter_error)?);
    }
    let matched = where_filter
        .filter
        .evaluate_chunk(
            executor,
            where_filter.partition,
            ChunkColumns {
                branch: branch_columns,
                state: state_columns,
                ordering_key: Vec::new(),
            },
            1,
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)?;
    Ok(!matched.is_empty())
}

/// Whether `record`, one branch's copied `state` row, meets `where_filter`. Only the fields the
/// condition reads become columns, each typed as its field is in the page.
async fn evaluate_inferencer_state_row(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: Option<&BranchKey>,
    plan: &InferencerStatePlan,
    record: &[f32],
) -> ReadResult<bool> {
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch, 1)
        .map_err(map_processor_filter_error)?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let Some(binding) = plan.bindings.get(col_idx) else {
            return Err(Report::new(ProcessorStatePageError::Filter));
        };
        let values = record_field(plan, record, col_idx)?;
        let column = columns::State::field_column(
            binding,
            arrow_array::Float32Array::from(values.to_vec()),
        )?;
        state_columns.push(typed_array_from_arrow(column).map_err(map_processor_filter_error)?);
    }
    let matched = where_filter
        .filter
        .evaluate_chunk(
            executor,
            where_filter.partition,
            ChunkColumns {
                branch: branch_columns,
                state: state_columns,
                ordering_key: Vec::new(),
            },
            1,
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)?;
    Ok(!matched.is_empty())
}
