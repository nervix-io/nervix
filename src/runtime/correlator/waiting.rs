//! The records a correlator branch keeps waiting for their partners, and what an inspection reads
//! of them.
//!
//! Layer: data plane.
//! - **Owns.** How a record starts and stops waiting on either side of a correlator branch, each
//!   side's journal of the records it holds, and taking out the records that time out or that the
//!   branch releases.
//! - **Depends on.** The correlator's waiting records and the held-rows journal.
//! - **Must not know.** Correlator programs, comparisons or the branch task that runs them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::{runtime::state_memory::slots, std_collection_memory};

impl CorrelatorPendingMessage {
    /// `message`, arriving at `received_at` with the materialized state it was evaluated with.
    pub(in crate::runtime) fn arriving(
        received_at: Timestamp,
        message: RelayMessage,
        materialized_state: Arc<CorrelatorSideInputs>,
    ) -> Self {
        Self {
            received_at,
            message,
            materialized_state,
            held: None,
        }
    }
}

impl CorrelatorBranchState {
    pub(in crate::runtime) fn counted(line: &nervix_execution::HeldLine) -> Self {
        Self {
            held_left: HeldRowsJournal::counted(line),
            held_right: HeldRowsJournal::counted(line),
            line: Some(line.clone()),
            ..Self::default()
        }
    }

    pub(in crate::runtime) fn pending_storage_bytes(&self) -> u64 {
        let capacity = self.pending_left.capacity() + self.pending_right.capacity();
        let input_index =
            std_collection_memory::hash_set_bytes::<(usize, usize)>(self.waiting_inputs.capacity())
                .assured("the index of waiting input batches fits in memory");
        slots::<CorrelatorPendingMessage>(capacity) + input_index
    }

    pub(in crate::runtime) fn retained_side_input_bytes(&self) -> u64 {
        self.waiting_input_bytes
    }

    /// Read the materialized values once per arriving batch. Rows waiting from that batch share
    /// the map and its charge until the last row that needs it is released.
    pub(in crate::runtime) fn side_inputs(
        &self,
        values: HashMap<String, RuntimeValue>,
    ) -> Arc<CorrelatorSideInputs> {
        let memory = if let Some(line) = &self.line
            && values.capacity() != 0
        {
            let header = std_collection_memory::shared_allocation_bytes::<CorrelatorSideInputs>()
                .assured("an arrival's shared input header fits in memory");
            let table =
                std_collection_memory::hash_set_bytes::<(String, RuntimeValue)>(values.capacity())
                    .assured("an arrival's materialized field table fits in memory");
            let bytes = values
                .iter()
                .fold(slots::<u8>(header) + table, |bytes, (name, value)| {
                    bytes
                        + slots::<u8>(name.capacity())
                        + value
                            .heap_bytes()
                            .assured("a materialized field value fits in memory")
                });
            Some(line.hold(bytes))
        } else {
            None
        };
        Arc::new(CorrelatorSideInputs { values, memory })
    }

    fn hold_inputs(&mut self, inputs: &Arc<CorrelatorSideInputs>) {
        if let Some(memory) = &inputs.memory {
            let count = self
                .waiting_inputs
                .entry(Arc::as_ptr(inputs).addr())
                .or_default();
            if *count == 0 {
                self.waiting_input_bytes += memory.bytes();
            }
            *count += 1;
        }
    }

    fn release_inputs(&mut self, inputs: &Arc<CorrelatorSideInputs>) {
        if let Some(memory) = &inputs.memory {
            let identity = Arc::as_ptr(inputs).addr();
            let count = self
                .waiting_inputs
                .get_mut(&identity)
                .assured("the values were recorded when this row started waiting");
            *count -= 1;
            if *count == 0 {
                self.waiting_inputs.remove(&identity);
                self.waiting_input_bytes -= memory.bytes();
            }
        }
    }

    /// A state whose records `left` and `right` already wait, each side in the given order.
    #[cfg(test)]
    pub(super) fn waiting_on(
        left: Vec<CorrelatorPendingMessage>,
        right: Vec<CorrelatorPendingMessage>,
    ) -> Self {
        let mut state = Self::default();
        for pending in left {
            state.wait_on(CorrelatorSide::Left, pending);
        }
        for pending in right {
            state.wait_on(CorrelatorSide::Right, pending);
        }
        state
    }

    /// The records waiting on the left and on the right, each in the order they arrived.
    pub(in crate::runtime) fn waiting(
        &self,
    ) -> (&[CorrelatorPendingMessage], &[CorrelatorPendingMessage]) {
        (&self.pending_left, &self.pending_right)
    }

    /// How many records wait on both sides.
    pub(in crate::runtime) fn waiting_records(&self) -> usize {
        self.pending_left
            .len()
            .checked_add(self.pending_right.len())
            .assured("records a node holds in memory are fewer than usize::MAX")
    }

    /// Whether one of the waiting records still owes its source an answer.
    pub(in crate::runtime) fn owes_an_answer(&self) -> bool {
        self.unanswered != 0
    }

    /// When the first waiting record times out, `max_time` after it arrived.
    pub(in crate::runtime) fn next_timeout(&self, max_time: Duration) -> Option<Timestamp> {
        self.pending_left
            .iter()
            .chain(self.pending_right.iter())
            .map(|entry| checked_add_duration_to_timestamp(entry.received_at, max_time))
            .min()
    }

    /// What an inspection reads of the left and the right side now; later changes of this state
    /// never reach it.
    pub(in crate::runtime) fn held_snapshots(
        &mut self,
    ) -> (
        HeldRowsSnapshot<HeldCorrelatorRecord>,
        HeldRowsSnapshot<HeldCorrelatorRecord>,
    ) {
        (self.held_left.snapshot(), self.held_right.snapshot())
    }

    /// Makes `pending` wait on `side`, after every record waiting there.
    pub(in crate::runtime) fn wait_on(
        &mut self,
        side: CorrelatorSide,
        mut pending: CorrelatorPendingMessage,
    ) {
        self.hold_inputs(&pending.materialized_state);
        if !pending.message.acks.is_empty() {
            self.unanswered = self
                .unanswered
                .checked_add(1)
                .assured("records a node holds in memory are fewer than usize::MAX");
        }
        let (waiting, held) = match side {
            CorrelatorSide::Left => (&mut self.pending_left, &mut self.held_left),
            CorrelatorSide::Right => (&mut self.pending_right, &mut self.held_right),
        };
        pending.held = Some(held.hold(HeldCorrelatorRecord {
            row: pending.message.record.clone(),
            received_at: pending.received_at,
        }));
        waiting.push(pending);
    }

    /// Records that `pending`, which waited on `side`, waits no more.
    pub(super) fn stop_waiting(
        &mut self,
        side: CorrelatorSide,
        pending: &CorrelatorPendingMessage,
    ) {
        self.release_inputs(&pending.materialized_state);
        if !pending.message.acks.is_empty() {
            self.unanswered = self
                .unanswered
                .checked_sub(1)
                .assured("the record counted when it started waiting, with the same shares");
        }
        let held = match side {
            CorrelatorSide::Left => &mut self.held_left,
            CorrelatorSide::Right => &mut self.held_right,
        };
        let entry = pending
            .held
            .verified("every record taken from a side waited on that side");
        held.release(entry);
    }

    /// Takes out every waiting record that waited `max_time` by `now`, left first, each side in
    /// the order its records arrived, with the side each one waited on.
    pub(in crate::runtime) fn take_timed_out(
        &mut self,
        max_time: Duration,
        now: Timestamp,
    ) -> Vec<(CorrelatorSide, RelayMessage)> {
        let mut timed_out = Vec::new();
        for side in [CorrelatorSide::Left, CorrelatorSide::Right] {
            let waiting = match side {
                CorrelatorSide::Left => std::mem::take(&mut self.pending_left),
                CorrelatorSide::Right => std::mem::take(&mut self.pending_right),
            };
            let mut remaining = Vec::with_capacity(waiting.len());
            for entry in waiting {
                if checked_add_duration_to_timestamp(entry.received_at, max_time) <= now {
                    self.stop_waiting(side, &entry);
                    timed_out.push((side, entry.message));
                } else {
                    remaining.push(entry);
                }
            }
            match side {
                CorrelatorSide::Left => self.pending_left = remaining,
                CorrelatorSide::Right => self.pending_right = remaining,
            }
        }
        timed_out
    }

    /// Takes out every waiting record, left first, each side in the order its records arrived.
    pub(in crate::runtime) fn release_all(&mut self) -> Vec<CorrelatorPendingMessage> {
        let mut released = std::mem::take(&mut self.pending_left);
        released.extend(std::mem::take(&mut self.pending_right));
        self.held_left.clear();
        self.held_right.clear();
        self.waiting_inputs.clear();
        self.waiting_input_bytes = 0;
        self.unanswered = 0;
        released
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::{
        runtime_ack::AckSet,
        runtime_schema::{RuntimeValue, test_runtime_row},
    };

    /// A record that arrives at `received_at` and carries `acks`.
    fn arriving(received_at: Timestamp, acks: AckSet) -> CorrelatorPendingMessage {
        CorrelatorPendingMessage::arriving(
            received_at,
            RelayMessage {
                key: None,
                record: test_runtime_row([("id".to_string(), RuntimeValue::U32(1))]),
                acks,
            },
            Arc::new(CorrelatorSideInputs::default()),
        )
    }

    fn with_a_source() -> AckSet {
        let (acks, _source) = AckSet::root();
        acks
    }

    #[test]
    fn a_branch_owes_an_answer_until_no_record_with_a_source_waits() {
        let max_time = Duration::from_secs(60);
        let now = Timestamp::now();
        let mut state = CorrelatorBranchState::default();
        for side in [CorrelatorSide::Left, CorrelatorSide::Right] {
            state.wait_on(side, arriving(now, AckSet::empty()));
        }
        assert!(
            !state.owes_an_answer(),
            "nobody waits for a record of a DETACHED input"
        );

        state.wait_on(CorrelatorSide::Right, arriving(now, with_a_source()));
        assert!(state.owes_an_answer());
        let timed_out =
            state.take_timed_out(max_time, checked_add_duration_to_timestamp(now, max_time));
        assert_eq!(timed_out.len(), 3);
        assert!(!state.owes_an_answer(), "every record timed out");

        for _ in 0..2 {
            state.wait_on(CorrelatorSide::Left, arriving(now, with_a_source()));
        }
        let candidates = take_correlator_opposite_pending(&mut state, CorrelatorSide::Right);
        let pair = state
            .settle_comparison(
                CorrelatorSide::Right,
                CorrelatorMatchPolicy::Earliest,
                arriving(now, with_a_source()),
                candidates,
                Ok(BooleanBuffer::new_set(2)),
            )
            .assured("the comparison answered for both candidates");
        assert!(pair.is_some());
        assert!(
            !state.owes_an_answer(),
            "one match left with the pair and the other one was acknowledged"
        );

        state.wait_on(CorrelatorSide::Left, arriving(now, with_a_source()));
        assert_eq!(state.release_all().len(), 1);
        assert!(!state.owes_an_answer(), "the branch let go of every record");
    }
}
