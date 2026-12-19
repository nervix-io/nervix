//! Layer: data plane.
//! Owns: tensor-row paging, complete selected counts and the exact immutable-cut fingerprint.
//! Depends on: admitted native publications, validated state plans and Arrow column builders.
//! Must not know: Models, Plexus, transport, Row frames or rendering.

use columns::{HeaderCapacity, TensorCapacity};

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
    /// The bindings each selected branch returns, in the branches' order.
    planned: Vec<std::ops::Range<usize>>,
    tensor_rows: Vec<usize>,
    headers: HeaderCapacity,
    /// What retaining one branch's publication takes while the page copies its tensors.
    retained_bytes: u64,
    /// The charge reused for the one branch publication held while its tensors are copied.
    retained: u64,
    reply: PageReply,
    /// The bytes set aside so far for the bodies of a reply to another node.
    bodies: u64,
}

/// One page of the selected branches' tensors. It counts every branch in `captured` and admits
/// tensor rows, past those a resumed page skips, while its bounds and the bulk memory left can hold
/// each; every row after its first is optional. `retain` then reads again, with its publication,
/// each branch whose tensors the page returns, in order, or `None` for one whose publication went
/// away, and the page copies the branch's tensors from that publication before it retains the
/// next.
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
        let bindings = plan.bindings.len();
        let sections = bindings
            .checked_add(1)
            .assured("a resident declaration and its header fit usize");
        let headers = HeaderCapacity::default();
        let fixed_tensor = checked_add(TensorCapacity::objects()?, slots::<i32>(4)?)?;
        let tensors = u64::try_from(bindings).assured("a resident state declaration fits u64");
        let columns = tensors
            .checked_mul(fixed_tensor)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        let mut fixed = 0;
        for bytes in [
            slots::<std::ops::Range<usize>>(branches)?,
            slots::<usize>(bindings)?,
            slots::<(columns::Tensors, TensorCapacity)>(bindings)?,
            slots::<ProcessorStateSectionColumns>(sections)?,
            headers.allocation()?,
            columns,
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
            tensor_rows: vec![0; bindings],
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

    /// Counts one selected `branch` into the complete counts and plans which of its tensors the
    /// page returns.
    fn count(
        &mut self,
        branch: &CapturedBranch,
        plan: &InferencerStatePlan,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        let fingerprint = branch.key.as_ref().map(BranchKey::fingerprint);
        self.counts.branches = checked_add(self.counts.branches, u64::from(fingerprint.is_some()))?;
        let entries = u64::try_from(plan.bindings.len()).assured("a state declaration fits u64");
        self.counts.rows = checked_add(self.counts.rows, entries)?;
        self.counts.bytes = checked_add(self.counts.bytes, plan.bytes_per_branch)?;
        self.counts.resident_memory = Some(nervix_models::ResidentStateMemory {
            private_bytes: self.counts.bytes,
            shared_input_bytes: 0,
        });
        if self.skip > 0 && self.skip <= entries {
            self.previous = fingerprint;
        }
        let skipped = self.skip.min(entries);
        self.skip = self
            .skip
            .checked_sub(skipped)
            .verified("skipped is bounded by the remaining offset");
        let first = usize::try_from(skipped).assured("a skip within a declaration fits usize");
        let mut end = first;
        for (index, binding) in plan.bindings.iter().enumerate().skip(first) {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            if !self.admit(index, binding, branch, end == first)? {
                break;
            }
            end = end
                .checked_add(1)
                .assured("a branch returns no more tensors than it declares");
        }
        assert!(self.planned.len() < self.planned.capacity());
        self.planned.push(first..end);
        Ok(())
    }

    /// Admits one of `branch`'s tensor rows, if the page's bounds and the bulk memory left can hold
    /// it now. The branch's `first` returned row also retains the branch's publication while the
    /// page copies its tensors and, for another node, sets aside the body of its header row.
    fn admit(
        &mut self,
        index: usize,
        binding: &InferencerStatePortPlan,
        branch: &CapturedBranch,
        first: bool,
    ) -> ReadResult<bool> {
        if self.rows_left == 0 {
            return Ok(false);
        }
        let rows = self.tensor_rows[index];
        let next = rows
            .checked_add(1)
            .assured("the page's row limit bounds its tensors");
        let before = TensorCapacity::new(binding, rows)?;
        let after = TensorCapacity::new(binding, next)?;
        let bytes = after
            .body()?
            .checked_sub(before.body()?)
            .assured("one more row grows the body");
        if bytes > self.bytes_left {
            self.rows_left = 0;
            return Ok(false);
        }
        let tensors = after
            .buffers()?
            .checked_sub(before.buffers()?)
            .assured("one more row grows its buffers");
        let headers = if first {
            self.headers.with_branch(branch)?
        } else {
            self.headers
        };
        let header = headers
            .buffers()?
            .checked_sub(self.headers.buffers()?)
            .assured("an added header grows its buffers");
        let runs = slots::<ProcessorStateRun>(if first { 2 } else { 1 })?;
        let working = checked_add(checked_add(tensors, header)?, runs)?;
        // The copy loop releases each publication before borrowing the next one.
        let retained = if self.returned == 0 {
            self.retained_bytes
        } else {
            0
        };
        let body = self.row_body_bytes(bytes, branch, first, rows == 0)?;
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
        self.tensor_rows[index] = next;
        self.headers = headers;
        self.retained = checked_add(self.retained, retained)?;
        self.bodies = bodies;
        Ok(true)
    }

    fn row_body_bytes(
        &self,
        tensor_bytes: u64,
        branch: &CapturedBranch,
        first_for_branch: bool,
        first_for_tensor: bool,
    ) -> ReadResult<u64> {
        let PageReply::Remote { framing, .. } = self.reply else {
            return Ok(0);
        };
        let mut body = tensor_bytes;
        if first_for_tensor {
            body = checked_add(body, framing)?;
        }
        if first_for_branch {
            body = checked_add(body, columns::Headers::row_bytes(branch))?;
            if self.returned == 0 {
                body = checked_add(body, framing)?;
            }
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
    /// branch it returns tensors from, those tensors and the branch's header, copied from the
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
        let mut tensors = Vec::with_capacity(plan.bindings.len());
        for (index, binding) in plan.bindings.iter().enumerate() {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let capacity = TensorCapacity::new(binding, self.tensor_rows[index])?;
            tensors.push((columns::Tensors::new(index, &capacity)?, capacity));
        }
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
            if !planned.is_empty() && !ended {
                match retain(branch)? {
                    Some(retained) => publication = Some(retained),
                    None => ended = true,
                }
            }
            // A branch the page returns tensors from is named by the cut it copies them from.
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
            for index in planned.clone() {
                cancellation
                    .check()
                    .change_context(ProcessorStatePageError::Admission)?;
                tensors[index]
                    .0
                    .append(retained.value()?, &plan.bindings[index], cancellation)?;
                let section =
                    u32::try_from(index).change_context(ProcessorStatePageError::Columns)?;
                extend_runs(
                    &mut runs,
                    ProcessorStateSection::Tensor(section),
                    &branch.key,
                );
                filled = checked_add(filled, 1)?;
            }
            headers.append(&retained, plan.bytes_per_branch)?;
            last = fingerprint;
        }
        self.order_header_runs(&branches, filled, &mut runs);
        assert_eq!(
            runs.capacity(),
            run_capacity,
            "the declared run allocation did not grow"
        );
        // Every returned branch's tensors are copied, so the page retains no publication any more.
        let (publications_charge, memory) = self
            .memory
            .split(self.retained)
            .change_context(ProcessorStatePageError::Admission)?;
        drop(publications_charge);
        let sections =
            finish_columns(headers, self.headers, tensors, branches.len(), cancellation)?;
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

    /// Header runs precede the tensor runs. Append the headers for the copied prefix and move
    /// them to the front in place, using the one admitted run allocation.
    fn order_header_runs(
        &self,
        branches: &[CapturedBranch],
        mut tensors_left: u64,
        runs: &mut Vec<ProcessorStateRun>,
    ) {
        let tensor_runs = runs.len();
        for (branch, planned) in branches.iter().zip(&self.planned) {
            if tensors_left == 0 {
                break;
            }
            if !planned.is_empty() {
                extend_runs(runs, ProcessorStateSection::Header, &branch.key);
                let copied =
                    u64::try_from(planned.len()).assured("a branch's tensor count fits u64");
                tensors_left = tensors_left
                    .checked_sub(copied)
                    .assured("each copied branch supplied its whole planned range");
            }
        }
        runs.rotate_left(tensor_runs);
    }
}

/// Finish one header and each declared tensor section in page order.
fn finish_columns(
    headers: columns::Headers,
    header_capacity: HeaderCapacity,
    tensors: Vec<(columns::Tensors, TensorCapacity)>,
    branches: usize,
    cancellation: &Cancellation,
) -> ReadResult<Vec<ProcessorStateSectionColumns>> {
    let total = u64::try_from(branches).assured("an admitted branch count fits u64");
    let capacity = tensors
        .len()
        .checked_add(1)
        .assured("a resident state declaration and its header fit usize");
    let mut sections = Vec::with_capacity(capacity);
    sections.push(headers.finish(total, header_capacity)?);
    for (tensor, capacity) in tensors {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        sections.push(tensor.finish(total, &capacity)?);
    }
    Ok(sections)
}

/// Parameters for reading one named table (`header` or `tensor_N`) of an inferencer unit.
pub(super) struct InferencerTableRequest<'a> {
    pub(super) captured: CapturedBranches,
    pub(super) plan: &'a InferencerStatePlan,
    pub(super) table: ProcessorStateSection,
    pub(super) after: Option<(Option<BranchKeyFingerprint>, u64)>,
    pub(super) bounds: ProcessorStatePageBounds,
    pub(super) memory: Reservation,
}

/// Unfiltered single-table read (`header` or `tensor_N`) of an inferencer unit.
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
        ProcessorStateSection::Tensor(tensor_idx) => {
            build_tensor_table(ctx, tensor_idx, retain, cancellation)
        }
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

fn try_admit_tensor_row(
    admission: &mut InferencerRowAdmission,
    memory: &mut Reservation,
    binding: &InferencerStatePortPlan,
    current_rows: usize,
    retain_delta: u64,
) -> ReadResult<bool> {
    let before = TensorCapacity::new(binding, current_rows)?;
    let after_cap = TensorCapacity::new(binding, current_rows + 1)?;
    let row_bytes = after_cap
        .body()?
        .checked_sub(before.body()?)
        .assured("one more row grows the body");
    let delta_buf = after_cap
        .buffers()?
        .checked_sub(before.buffers()?)
        .assured("one more row grows its buffers");
    admission.admit_row(
        memory,
        current_rows == 0,
        row_bytes,
        delta_buf,
        retain_delta,
    )
}

fn extract_tensor_parts(
    retained: &RetainedBranch,
    binding_idx: usize,
    binding: &InferencerStatePortPlan,
) -> ReadResult<(Vec<u64>, Vec<f32>)> {
    let (raw_shape, raw_values) = retained
        .value()?
        .generation
        .tensor(binding_idx)
        .change_context(ProcessorStatePageError::Columns)?;
    if raw_values.len() != binding.elements || raw_shape.len() != binding.schema.dimensions.len() {
        return Err(Report::new(ProcessorStatePageError::Columns));
    }
    let shape = raw_shape
        .iter()
        .map(|axis| u64::try_from(*axis).change_context(ProcessorStatePageError::Columns))
        .collect::<ReadResult<Vec<_>>>()?;
    Ok((shape, raw_values.to_vec()))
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

fn build_tensor_table(
    ctx: InferencerTableContext<'_>,
    tensor_idx: u32,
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
    let binding_idx =
        usize::try_from(tensor_idx).change_context(ProcessorStatePageError::Columns)?;
    let binding = plan
        .bindings
        .get(binding_idx)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
    let fixed_tensor = checked_add(TensorCapacity::objects()?, slots::<i32>(4)?)?;
    reserve(&mut memory, fixed_tensor)?;
    let mut admission = InferencerRowAdmission::new(bounds);
    let mut rows = 0_usize;
    for _branch in captured.branches.iter().skip(skip_branches) {
        let retain_delta = if rows == 0 { retained_bytes } else { 0 };
        if !try_admit_tensor_row(&mut admission, &mut memory, binding, rows, retain_delta)? {
            break;
        }
        rows += 1;
    }
    let capacity = TensorCapacity::new(binding, rows)?;
    let mut tensors = columns::Tensors::new(binding_idx, &capacity)?;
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
            tensors.append(retained.value()?, binding, cancellation)?;
            extend_runs(
                &mut runs,
                ProcessorStateSection::Tensor(tensor_idx),
                &branch.key,
            );
            filled = checked_add(filled, 1)?;
            last = fp;
        }
    }
    let (pub_charge, memory) = memory
        .split(admission.retained_charge)
        .change_context(ProcessorStatePageError::Admission)?;
    drop(pub_charge);
    let section = tensors.finish(total_rows, &capacity)?;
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

/// Filtered single-table read (`header` or `tensor_N`) of an inferencer unit.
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
        ProcessorStateSection::Tensor(tensor_idx) => {
            build_filtered_tensor_table(executor, ctx, tensor_idx, retain, where_filter).await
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

async fn build_filtered_tensor_table(
    executor: &Executor,
    ctx: InferencerTableContext<'_>,
    tensor_idx: u32,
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
    let binding_idx =
        usize::try_from(tensor_idx).change_context(ProcessorStatePageError::Columns)?;
    let binding = plan
        .bindings
        .get(binding_idx)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
    let fixed_tensor = checked_add(TensorCapacity::objects()?, slots::<i32>(4)?)?;
    reserve(&mut memory, fixed_tensor)?;
    let mut digest = nervix_crypto::digest::Sha256::new();
    digest.update(b"nervix/state-inspection/inference-publications");
    let mut generation = 0_u64;
    let mut runs = Vec::new();
    let mut examined_offsets = Vec::new();
    let mut last = None;
    let mut admission = InferencerRowAdmission::new(bounds);
    let mut full = admission.rows_left == 0;
    let mut kept: Vec<(Vec<u64>, Vec<f32>)> = Vec::new();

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
        let (shape, values) = extract_tensor_parts(&retained, binding_idx, binding)?;
        let key = retained.branch.key.clone();
        drop(retained);
        drop(retained_guard);

        let matched = match pre_match {
            Some(true) => true,
            _ => {
                evaluate_inferencer_tensor_row(
                    executor,
                    where_filter,
                    key.as_ref(),
                    binding,
                    &shape,
                    &values,
                )
                .await?
            }
        };
        if !matched {
            continue;
        }
        if !try_admit_tensor_row(&mut admission, &mut memory, binding, kept.len(), 0)? {
            full = true;
            continue;
        }
        extend_runs(&mut runs, ProcessorStateSection::Tensor(tensor_idx), &key);
        kept.push((shape, values));
        examined_offsets.push(u64::try_from(idx).assured("branch index fits u64"));
        last = fp;
        full = admission.rows_left == 0;
    }
    let capacity = TensorCapacity::new(binding, kept.len())?;
    let mut tensors = columns::Tensors::new(binding_idx, &capacity)?;
    for (shape, values) in &kept {
        tensors.append_parts(binding, shape, values);
    }
    drop(kept);
    let section = tensors.finish(total_rows, &capacity)?;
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

async fn evaluate_inferencer_tensor_row(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: Option<&BranchKey>,
    plan: &InferencerStatePortPlan,
    shape: &[u64],
    values: &[f32],
) -> ReadResult<bool> {
    use arrow_array::{ArrayRef, StringArray};
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch, 1)
        .map_err(map_processor_filter_error)?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let array: ArrayRef = match col_idx {
            0 => StdArc::new(StringArray::from(vec![plan.input.as_str()])),
            1 => StdArc::new(StringArray::from(vec![plan.output.as_str()])),
            2 => {
                let mut builder = ListBuilder::new(UInt64Builder::with_capacity(shape.len()))
                    .with_field(StdArc::new(arrow_schema::Field::new(
                        "item",
                        arrow_schema::DataType::UInt64,
                        false,
                    )));
                for &axis in shape {
                    builder.values().append_value(axis);
                }
                builder.append(true);
                StdArc::new(builder.finish())
            }
            3 => {
                let mut builder = ListBuilder::new(Float32Builder::with_capacity(values.len()))
                    .with_field(StdArc::new(arrow_schema::Field::new(
                        "item",
                        arrow_schema::DataType::Float32,
                        false,
                    )));
                builder.values().append_slice(values);
                builder.append(true);
                StdArc::new(builder.finish())
            }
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
