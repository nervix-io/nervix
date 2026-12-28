//! Quiesce work counters and gauges retained per running domain node.
//!
//! Layer: data plane.
//! - **Owns.** Per-node admitted, parked, held, flush-obligation, unflushed-guest counters and
//!   quiesce scopes, together with the RAII work guards and branch gauges that publish into them.
//! - **Depends on.** The drain count, execution quiesce scopes, move-relay input queues,
//!   entity-gate purposes and branch runtime processor depths.
//! - **Must not know.** Plexus Models, consensus publication, placement decisions or hold leases.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained quiesce owner counts each admitted or parked unit of work"
    )
)]

use super::{QuiesceInputs, *};
use crate::runtime_drain_count::DrainCount;

/// One node's quiesce accounting.
///
/// A drain reads these counts while work moves between the kinds of work the node holds, so each
/// total it reads is a counter of its own rather than a sum taken across several. A sum can miss an
/// item that is between two counters at the moment they are read, and a drain that misses the last
/// item reports a node holding no work while it still holds one.
///
/// The counters also carry the unit's quiesce scope: engaged while a quiesce holds the unit, so the
/// work the unit has accepted may go on into the Quiesce Extra once its own extra is full, and a
/// pause completes on a node whose Data is stalled.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained quiesce owner counts each admitted or parked unit of work"
    )
)]
pub(in crate::runtime) struct NodeQuiesceCounters {
    /// Every work item this node holds in memory.
    outstanding: DrainCount,
    /// Everything in `outstanding` apart from messages parked on `REQUIRED WAIT` and outstanding
    /// force-flush obligations, which a local drain weighs on their own.
    admitted: DrainCount,
    /// Messages parked on `REQUIRED WAIT`, which a drain that ran out of time reports separately.
    parked: AtomicUsize,
    /// Force-flush obligations this node has not completed, reported the same way.
    force_flushes: AtomicUsize,
    /// Rows or records the node's processors hold until their time or their partner, which no
    /// drain or handoff waits for and a stop cuts.
    held: AtomicUsize,
    /// The node's branches whose WASM guest took input in since it was last asked to flush. A guest
    /// can keep that input where no other count shows it. The drain of a planned move waits for it,
    /// because the copy of a guest's state never holds it, and so does a swap that ends the unit.
    unflushed_guests: DrainCount,
    /// The node's branches that hold a record which waits for what only other input brings, while its
    /// source waits for the answer. Only the drain of a paused domain reads it, while the domain's
    /// units rest: one of them can have left that input. A record parked on `REQUIRED WAIT` waits like
    /// this too, and the domain's acknowledgement roots count it.
    waiting_records: AtomicUsize,
    /// The relay queues the node's tasks read. A queued batch is none of the node's work until the
    /// node takes it, and only the drain of a planned move tells one reader's backlog from another's.
    pub(super) inputs: QuiesceInputs,
    /// How often work arrived where this node keeps it until a force flush releases it, while a
    /// drain observed this node's admitted work: when it entered a route's flush buffer, or what a
    /// processor collects or buffers for its routes, and when a batch the node took in from a relay
    /// left the node's hands. The second shows what no buffer here announces: a batch a reingestor
    /// or an emitter collects, the messages an emitter counts apart, and a row a WASM guest keeps.
    /// It only rises, and a drain that releases work with force flushes compares it across its
    /// flushes: work that arrived after its flush ran waits for another one, even when its arrival
    /// left every count of work where it was, as a batch an ingestor handed its route or a batch its
    /// relay handed a processor that had already taken the flush does. Work that arrived before the
    /// drain registered is in the work its first reading holds.
    buffered_admissions: AtomicU64,
    /// The unit's quiesce scope, which every quiesce holding the unit engages.
    quiesce: nervix_execution::QuiesceScope,
}

impl Default for NodeQuiesceCounters {
    /// Counters of no node's executor: engaging their scope lets nothing through, for an owner
    /// built without one.
    fn default() -> Self {
        Self::with_scope(nervix_execution::QuiesceScope::detached())
    }
}

/// What one publisher of processor depths contributes to its node's quiesce accounting.
#[derive(Debug, Clone, Copy, Default)]
pub(in crate::runtime) struct NodeQuiesceContribution {
    /// Work items the node has admitted and has to finish.
    admitted: usize,
    /// Messages parked on required materialized state.
    parked: usize,
    /// Rows or records a processor holds until their time or their partner; no drain or handoff
    /// waits for them, and only a stop's view and report read them.
    held: usize,
    /// WASM guests that took input in since they were last asked to flush, which only the drain of a
    /// planned move and a swap that ends their unit wait for.
    unflushed_guests: usize,
    /// Branches that hold a record which waits for what only other input brings.
    waiting_records: usize,
}

impl NodeQuiesceContribution {
    fn total(self) -> usize {
        self.admitted
            .checked_add(self.parked)
            .assured("both counts total work items this node already holds in memory")
    }
}

impl From<BranchQuiesceDepths> for NodeQuiesceContribution {
    fn from(depths: BranchQuiesceDepths) -> Self {
        Self {
            admitted: depths
                .collected_inputs
                .checked_add(depths.output_buffers)
                .assured("both counts total batches this processor already holds in memory"),
            parked: depths.pending_materialized,
            held: depths.held_rows,
            unflushed_guests: usize::from(depths.unflushed_guest),
            waiting_records: usize::from(depths.waiting_record),
        }
    }
}

impl NodeQuiesceCounters {
    pub(in crate::runtime) fn outstanding_work(&self) -> usize {
        self.outstanding.load(Ordering::Acquire)
    }

    /// The admitted work this node holds, apart from messages parked on `REQUIRED WAIT` and
    /// outstanding force-flush obligations, which a local drain weighs on their own.
    pub(in crate::runtime) fn admitted_work(&self) -> usize {
        self.admitted.load(Ordering::Acquire)
    }

    /// The admitted work this node holds, for an observation that has just read the intake as
    /// quiesced.
    ///
    /// An ingestor counts what it admits before it reads whether it may. Read-modify-writes of one
    /// count are totally ordered, and each reads what the one before it left. So what was counted
    /// before this read is in it, and what is counted after it acquires this read, observes the
    /// quiesce and is not admitted. A plain load would leave a gap: it may return a count from
    /// before an increment that preceded it, although that admission read the intake as still open.
    /// A drain that joins the count with [`DrainCount::synchronize`] once its side quiesced the
    /// intake has closed that gap, and reads [`Self::admitted_work`].
    pub(in crate::runtime) fn admitted_work_after_quiesce(&self) -> usize {
        self.admitted.read()
    }

    /// Messages this node holds parked on required materialized state.
    pub(in crate::runtime) fn parked_work(&self) -> usize {
        self.parked.load(Ordering::Acquire)
    }

    /// Rows or records this node's processors hold until their time or their partner.
    pub(in crate::runtime) fn held_rows(&self) -> usize {
        self.held.load(Ordering::Acquire)
    }

    /// Force-flush obligations this node has taken on and not completed.
    pub(in crate::runtime) fn force_flush_obligations(&self) -> usize {
        self.force_flushes.load(Ordering::Acquire)
    }

    /// The force-flush obligations this node has taken on and not completed, for an observation that
    /// has just told the node's units what becomes of them. A unit reads that as it begins the flush
    /// it owes, so an obligation this read misses belongs to a flush that sees it, for the reason
    /// [`Self::admitted_work_after_quiesce`] gives.
    pub(in crate::runtime) fn force_flush_obligations_after_quiesce(&self) -> usize {
        self.force_flushes.fetch_add(0, Ordering::AcqRel)
    }

    /// This node's branches whose WASM guest took input in since it was last asked to flush.
    pub(in crate::runtime) fn unflushed_guests(&self) -> usize {
        self.unflushed_guests.load(Ordering::Acquire)
    }

    /// The count of `unflushed_guests`, which wakes a drain registered with it when one is flushed or
    /// ends.
    pub(in crate::runtime) fn unflushed_guest_count(&self) -> &DrainCount {
        &self.unflushed_guests
    }

    /// Whether a branch of this node holds a record that waits for what only other input brings. The
    /// branch counts it before it lets go of the turn that left the record waiting.
    pub(in crate::runtime) fn holds_waiting_record(&self) -> bool {
        self.waiting_records.load(Ordering::Acquire) != 0
    }

    /// How often work arrived where this node keeps it until a force flush releases it, while a
    /// drain observed this node's admitted work.
    pub(in crate::runtime) fn buffered_admissions(&self) -> u64 {
        self.buffered_admissions.load(Ordering::Relaxed)
    }

    pub(in crate::runtime) fn outstanding_work_for(&self, purpose: EntityGatePurpose) -> usize {
        match purpose {
            EntityGatePurpose::OwnershipHandoff | EntityGatePurpose::IngestorLayoutChange => {
                self.work_before_a_copy()
            }
            // A partition change carries parked messages to the unit's next supervisor.
            EntityGatePurpose::PartitionChange => self.owed_flushes_and_admitted_work(),
            EntityGatePurpose::ModelAlteration
            | EntityGatePurpose::DepartingIngestorUnits
            | EntityGatePurpose::WasmStateReset(_) => self.outstanding_work(),
        }
    }

    /// The flushes this node owes and the work it admitted. The flushes are read first: acquiring a
    /// completed one also observes the work it resumed from parking.
    fn owed_flushes_and_admitted_work(&self) -> usize {
        self.force_flush_obligations()
            .checked_add(self.admitted_work())
            .assured("both counts total work items this node already holds in memory")
    }

    /// The work a planned move waits for before it copies what this node's units save, and a swap
    /// before it ends them. Parked messages are none of it, since the unit's next owner gets them.
    ///
    /// A row goes from the node's hands to its guest, and a flush brings what the guest makes of it
    /// into a route's buffer, which is admitted work again. So the admitted work is read before the
    /// guests and once more after them. Whoever moves the row counts it at its next place before it
    /// leaves the last one, and each read acquires the update it reads, so one of the reads finds it.
    fn work_before_a_copy(&self) -> usize {
        let held = self
            .owed_flushes_and_admitted_work()
            .checked_add(self.unflushed_guests())
            .assured("every count totals items or branches this node already holds in memory");
        if held != 0 {
            return held;
        }
        self.admitted_work()
    }

    /// The count of `admitted_work`, which wakes a drain registered with it when work leaves.
    pub(in crate::runtime) fn admitted_count(&self) -> &DrainCount {
        &self.admitted
    }

    pub(in crate::runtime) fn drain_count(&self, purpose: EntityGatePurpose) -> &DrainCount {
        if purpose.keeps_parked_work() {
            &self.admitted
        } else {
            &self.outstanding
        }
    }

    /// Whether a drain waits for this node's work, so that whoever keeps some of it until a flush
    /// sends it on at once.
    pub(in crate::runtime) fn is_drain_observed(&self) -> bool {
        self.admitted.is_observed() || self.outstanding.is_observed()
    }

    /// Waits until no drain waits for this node's work. Every drain registers with the admitted
    /// work, whatever else it reads.
    pub(in crate::runtime) async fn undrained(&self) {
        self.admitted.unobserved().await;
    }

    /// Counts `items` of work this node has admitted.
    pub(in crate::runtime) fn admit(&self, items: usize) {
        self.outstanding.add(items);
        self.admitted.add(items);
    }

    /// Counts `items` of admitted work that entered a buffer a force flush releases. While a drain
    /// observes this node's admitted work, the arrival also counts in
    /// [`Self::buffered_admissions`] and wakes the drain: one whose flush ran before the work
    /// arrived flushes again.
    fn admit_buffered(&self, items: usize) {
        self.outstanding.add(items);
        self.admitted
            .add_announced(items, &self.buffered_admissions);
    }

    /// Withdraws `items` of admitted work this node has finished.
    pub(in crate::runtime) fn withdraw_admitted(&self, items: usize) {
        self.admitted.subtract(items);
        self.outstanding.subtract(items);
    }

    /// Withdraws one batch this node took in from a relay, once the node has put what it keeps of the
    /// batch where a force flush finds it. While a drain observes this node's admitted work, that
    /// counts in [`Self::buffered_admissions`] and wakes the drain like an entry in a buffer: no
    /// count shows a row a WASM guest keeps, and an emitter counts its messages apart.
    fn withdraw_taken_in(&self) {
        self.admitted
            .subtract_announced(1, &self.buffered_admissions);
        self.outstanding.subtract(1);
    }

    /// Parks `items` of admitted work on required materialized state, which leaves the node
    /// holding them and a local drain no longer waiting for them.
    fn park(&self, items: usize) {
        self.parked.fetch_add(items, Ordering::AcqRel);
        self.admitted.subtract(items);
    }

    /// Returns `items` parked on required materialized state to admitted work.
    fn resume(&self, items: usize) {
        self.admitted.add(items);
        self.parked.fetch_sub(items, Ordering::AcqRel);
    }

    /// Withdraws `items` this node parked on required materialized state and will not resume.
    fn withdraw_parked(&self, items: usize) {
        self.parked.fetch_sub(items, Ordering::AcqRel);
        self.outstanding.subtract(items);
    }

    /// Counters that hold nothing yet, for a unit whose quiesces engage `quiesce`.
    pub(in crate::runtime) fn with_scope(quiesce: nervix_execution::QuiesceScope) -> Self {
        Self {
            outstanding: DrainCount::default(),
            admitted: DrainCount::default(),
            parked: AtomicUsize::new(0),
            force_flushes: AtomicUsize::new(0),
            held: AtomicUsize::new(0),
            unflushed_guests: DrainCount::default(),
            waiting_records: AtomicUsize::new(0),
            inputs: QuiesceInputs::default(),
            buffered_admissions: AtomicU64::new(0),
            quiesce,
        }
    }

    /// The unit's quiesce scope.
    pub(in crate::runtime) fn quiesce_scope(&self) -> &nervix_execution::QuiesceScope {
        &self.quiesce
    }

    /// Hold the unit for one quiesce until the returned engagement is dropped.
    pub(in crate::runtime) fn engage_quiesce(&self) -> nervix_execution::QuiesceEngagement {
        self.quiesce.engage()
    }

    /// Counts one force-flush obligation this node has taken on.
    pub(in crate::runtime) fn begin_force_flush_obligation(&self) {
        self.outstanding.add(1);
        self.force_flushes.fetch_add(1, Ordering::AcqRel);
    }

    /// Withdraws one force-flush obligation, answering how many this node held before it.
    pub(in crate::runtime) fn complete_force_flush_obligation(&self) -> usize {
        let held = self.force_flushes.fetch_sub(1, Ordering::AcqRel);
        self.outstanding.complete_flush();
        held
    }

    /// Replaces `previous` with `next` as one publisher's contribution to these counts.
    ///
    /// Every count that rises is raised before any count falls, so a drain that reads while the
    /// replacement is underway sees at least the work the publisher holds and never less.
    fn replace_contribution(
        &self,
        previous: NodeQuiesceContribution,
        next: NodeQuiesceContribution,
    ) {
        let held = previous.total();
        let holding = next.total();
        if holding > held {
            self.outstanding.add(holding - held);
        }
        if next.admitted > previous.admitted {
            // What a processor collects or buffers for its routes is released by a force flush.
            self.admitted
                .add_announced(next.admitted - previous.admitted, &self.buffered_admissions);
        }
        if next.unflushed_guests > previous.unflushed_guests {
            self.unflushed_guests
                .add(next.unflushed_guests - previous.unflushed_guests);
        }
        Self::raise(&self.parked, previous.parked, next.parked);
        Self::raise(
            &self.waiting_records,
            previous.waiting_records,
            next.waiting_records,
        );
        if previous.admitted > next.admitted {
            self.admitted.subtract(previous.admitted - next.admitted);
        }
        if previous.unflushed_guests > next.unflushed_guests {
            self.unflushed_guests
                .subtract(previous.unflushed_guests - next.unflushed_guests);
        }
        Self::lower(&self.parked, previous.parked, next.parked);
        Self::lower(
            &self.waiting_records,
            previous.waiting_records,
            next.waiting_records,
        );
        if held > holding {
            self.outstanding.subtract(held - holding);
        }
        Self::raise(&self.held, previous.held, next.held);
        Self::lower(&self.held, previous.held, next.held);
    }

    fn raise(count: &AtomicUsize, previous: usize, next: usize) {
        if next <= previous {
            return;
        }
        let rise = next
            .checked_sub(previous)
            .verified("the branch above returned unless next is above previous");
        count.fetch_add(rise, Ordering::AcqRel);
    }

    fn lower(count: &AtomicUsize, previous: usize, next: usize) {
        if next >= previous {
            return;
        }
        let fall = previous
            .checked_sub(next)
            .verified("the branch above returned unless next is below previous");
        count.fetch_sub(fall, Ordering::AcqRel);
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained quiesce owner counts each admitted or parked unit of work"
    )
)]
pub(in crate::runtime) struct NodeQuiesceWorkGuard {
    pub(in crate::runtime) counters: Arc<NodeQuiesceCounters>,
    pub(in crate::runtime) required_materialized_wait: bool,
    /// Whether the work is a batch the node took in from a relay, so that the end of this guard is
    /// the batch's arrival in whatever the node keeps until a flush.
    taken_in: bool,
}

impl NodeQuiesceWorkGuard {
    pub(in crate::runtime) fn begin(counters: Arc<NodeQuiesceCounters>) -> Self {
        counters.admit(1);
        Self {
            counters,
            required_materialized_wait: false,
            taken_in: false,
        }
    }

    /// The same work, which is a batch the node took in from a relay.
    pub(in crate::runtime) fn for_taken_in_batch(mut self) -> Self {
        self.taken_in = true;
        self
    }

    pub(in crate::runtime) fn park_for_required_materialized_state(&mut self) {
        if self.required_materialized_wait {
            return;
        }
        self.counters.park(1);
        self.required_materialized_wait = true;
    }

    pub(in crate::runtime) fn resume_from_required_materialized_state(&mut self) {
        if !self.required_materialized_wait {
            return;
        }
        self.counters.resume(1);
        self.required_materialized_wait = false;
    }
}

impl Drop for NodeQuiesceWorkGuard {
    fn drop(&mut self) {
        if self.required_materialized_wait {
            self.counters.withdraw_parked(1);
            return;
        }
        if self.taken_in {
            self.counters.withdraw_taken_in();
            return;
        }
        self.counters.withdraw_admitted(1);
    }
}

/// Publishes the depth of one task's output buffers into its node's quiesce accounting.
///
/// A batch that a node has accepted but not yet released to its destination is work that node
/// holds in memory, so an entity gate or an ownership handoff has to be able to see it. The gauge
/// owns the count it contributed, so dropping the task that owns the buffers withdraws exactly
/// that contribution and nothing else.
pub(in crate::runtime) struct OutputBufferQuiesceGauge {
    counters: Arc<NodeQuiesceCounters>,
    output_buffers: usize,
}

impl OutputBufferQuiesceGauge {
    pub(in crate::runtime) fn new(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self {
            counters,
            output_buffers: 0,
        }
    }

    pub(in crate::runtime) fn counters(&self) -> Arc<NodeQuiesceCounters> {
        self.counters.clone()
    }

    pub(in crate::runtime) fn add_batch(&mut self) {
        self.output_buffers = self
            .output_buffers
            .checked_add(1)
            .assured("the count cannot exceed the batches this task holds in memory");
        self.counters.admit_buffered(1);
    }

    pub(in crate::runtime) fn remove_batches(&mut self, count: usize) {
        self.output_buffers = self
            .output_buffers
            .checked_sub(count)
            .verified("only batches counted when they entered this buffer can be removed");
        self.counters.withdraw_admitted(count);
    }
}

impl Drop for OutputBufferQuiesceGauge {
    fn drop(&mut self) {
        self.counters.withdraw_admitted(self.output_buffers);
    }
}

pub(in crate::runtime) struct BranchQuiesceGauges {
    counters: Arc<NodeQuiesceCounters>,
    published: NodeQuiesceContribution,
}

/// The depths a processor contributes to its node's quiesce accounting, read together so one
/// observation reports a single consistent view of the processor.
#[derive(Debug, Clone, Copy, Default)]
pub(in crate::runtime) struct BranchQuiesceDepths {
    pub(in crate::runtime) collected_inputs: usize,
    pub(in crate::runtime) pending_materialized: usize,
    pub(in crate::runtime) output_buffers: usize,
    /// Rows a reorderer holds until their time, records a correlator holds until their partner,
    /// or rows a window retains whose acknowledgements stay pending, which no drain waits for and
    /// a stop cuts.
    pub(in crate::runtime) held_rows: usize,
    /// Whether the processor's WASM guest took input in since it was last asked to flush. It can
    /// keep those rows where no other depth shows them, and only the drain of a planned move waits
    /// until it was asked again.
    pub(in crate::runtime) unflushed_guest: bool,
    /// Whether the processor holds a record that waits for what only other input brings, while its
    /// source waits for the answer. A paused domain's units rest only while no branch holds one.
    pub(in crate::runtime) waiting_record: bool,
}

impl BranchQuiesceGauges {
    pub(in crate::runtime) fn new(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self {
            counters,
            published: NodeQuiesceContribution::default(),
        }
    }

    /// Publishes what the branch's `processor` holds, in a unit on `course`.
    pub(in crate::runtime) fn observe(
        &mut self,
        branch: &BranchRuntime,
        processor: &ModelName,
        course: UnitCourse,
    ) {
        let depths = match branch.processors.get(processor) {
            Some(processor) => BranchQuiesceDepths {
                collected_inputs: processor
                    .input_collectors
                    .values()
                    .map(|collector| collector.pending_len())
                    .sum(),
                pending_materialized: processor.pending_materialized.len(),
                output_buffers: processor
                    .operation
                    .output_routes()
                    .routes
                    .iter()
                    .map(|output| output.pending.len())
                    .sum(),
                held_rows: processor.operation.held_rows(),
                unflushed_guest: processor.operation.has_unflushed_guest(),
                waiting_record: processor.operation.holds_waiting_record(course),
            },
            None => BranchQuiesceDepths::default(),
        };
        self.publish(depths);
    }

    /// Whether the branch held nothing when its last event ended: no batch it has to finish, no
    /// message parked on required materialized state, and no row that waits for its time or its
    /// partner.
    pub(in crate::runtime) fn holds_nothing(&self) -> bool {
        self.published.total() == 0 && self.published.held == 0
    }

    /// Replaces this processor's contribution to its node's quiesce accounting with `depths`.
    ///
    /// The depths are published together because a batch that left an input collector for an
    /// output buffer is admitted work throughout the move, and one that left for the materialized
    /// queue is work the node holds throughout it. Publishing each depth on its own would open a
    /// gap in the totals a drain reads.
    pub(in crate::runtime) fn publish(&mut self, depths: BranchQuiesceDepths) {
        let publishing = NodeQuiesceContribution::from(depths);
        self.counters
            .replace_contribution(self.published, publishing);
        self.published = publishing;
    }
}

impl Drop for BranchQuiesceGauges {
    fn drop(&mut self) {
        self.counters
            .replace_contribution(self.published, NodeQuiesceContribution::default());
    }
}
