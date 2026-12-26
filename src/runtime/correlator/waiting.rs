//! The records a correlator branch keeps waiting for their partners, and what an inspection reads
//! of them.
//!
//! Layer: data plane.
//! - **Owns.** How a record starts and stops waiting on either side of a correlator branch, the
//!   index of each side's waiting records by the key they wait under, pairing an arriving record
//!   with the records waiting under an equal key, each side's journal of the records it holds, and
//!   taking out the records that time out or that the branch releases.
//! - **Depends on.** The correlator's waiting records, their keys and the held-rows journal.
//! - **Must not know.** Correlator programs, how a key is computed or the branch task that runs
//!   them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::hash_map::Entry;

use super::*;
use crate::{runtime::state_memory::slots, std_collection_memory};

/// The records waiting on one side of a branch under one key, in the order they arrived, and what
/// that key occupies.
#[derive(Debug)]
struct KeyGroup {
    records: Vec<CorrelatorPendingMessage>,
    key_bytes: u64,
}

/// The records waiting on one side of a correlator branch, by the key each waits under. The
/// arrival number each record took keeps their order across keys.
#[derive(Debug, Default)]
pub(super) struct WaitingSide {
    groups: HashMap<CorrelationKeyValue, KeyGroup>,
    /// The records that wait on this side.
    records: usize,
    /// The slots of every group's list, which the side's storage measure counts.
    record_slots: usize,
    /// The bytes the keys of this side's groups occupy.
    key_bytes: u64,
    /// The arrival number the next record to wait takes.
    next_arrival: u64,
}

impl WaitingSide {
    /// Takes out the records waiting under `key`, in the order they arrived.
    fn take(&mut self, key: &CorrelationKeyValue) -> Option<Vec<CorrelatorPendingMessage>> {
        let group = self.groups.remove(key)?;
        self.forget(&group);
        Some(group.records)
    }

    /// Stops counting `group`, which left the side.
    fn forget(&mut self, group: &KeyGroup) {
        self.records = self
            .records
            .checked_sub(group.records.len())
            .verified("a side counts every record its groups hold");
        self.record_slots = self
            .record_slots
            .checked_sub(group.records.capacity())
            .verified("a side counts the slots of every group it holds");
        self.key_bytes = self
            .key_bytes
            .checked_sub(group.key_bytes)
            .verified("a side counts the bytes of every key it holds");
    }

    /// Every waiting record, in the order they arrived.
    #[cfg(test)]
    fn in_arrival_order(&self) -> Vec<&CorrelatorPendingMessage> {
        let mut records = Vec::with_capacity(self.records);
        for group in self.groups.values() {
            records.extend(group.records.iter());
        }
        records.sort_unstable_by_key(|pending| pending.arrival);
        records
    }

    /// Takes out every record that waited `max_time` by `now`, in the order they arrived.
    fn take_timed_out(
        &mut self,
        max_time: Duration,
        now: Timestamp,
    ) -> Vec<CorrelatorPendingMessage> {
        let mut timed_out = Vec::new();
        let mut emptied = Vec::new();
        let expired = |pending: &mut CorrelatorPendingMessage| {
            checked_add_duration_to_timestamp(pending.received_at, max_time) <= now
        };
        for (key, group) in &mut self.groups {
            // The records that stay keep their order and their group's list, so the slots the
            // side counts for a group that keeps a record stay as they were.
            timed_out.extend(group.records.extract_if(.., expired));
            if group.records.is_empty() {
                emptied.push(key.clone());
            }
        }
        self.records = self
            .records
            .checked_sub(timed_out.len())
            .verified("a side counts every record its groups hold");
        for key in emptied {
            let group = self
                .groups
                .remove(&key)
                .verified("the emptied group was found in this side above");
            self.forget(&group);
        }
        timed_out.sort_unstable_by_key(|pending| pending.arrival);
        timed_out
    }

    /// Takes out every record, in the order they arrived.
    fn take_all(&mut self) -> Vec<CorrelatorPendingMessage> {
        let mut records = Vec::with_capacity(self.records);
        for (_, group) in self.groups.drain() {
            records.extend(group.records);
        }
        records.sort_unstable_by_key(|pending| pending.arrival);
        self.records = 0;
        self.record_slots = 0;
        self.key_bytes = 0;
        records
    }
}

impl CorrelatorSideInputs {
    /// What the captured values occupy, however many records share them.
    pub(in crate::runtime) fn allocation_bytes(&self) -> u64 {
        Self::shared_bytes(&self.values)
    }

    /// What `values` occupy once shared: the shared header, the table, and every name and value on
    /// the heap.
    fn shared_bytes(values: &HashMap<String, RuntimeValue>) -> u64 {
        let header = std_collection_memory::shared_allocation_bytes::<Self>()
            .assured("an arrival's shared input header fits in memory");
        let table =
            std_collection_memory::hash_set_bytes::<(String, RuntimeValue)>(values.capacity())
                .assured("an arrival's materialized field table fits in memory");
        let mut bytes = slots::<u8>(header)
            .checked_add(table)
            .assured("an arrival's materialized field table fits in memory");
        for (name, value) in values {
            let value_bytes = value
                .heap_bytes()
                .assured("a materialized field value fits in memory");
            bytes = bytes
                .checked_add(slots::<u8>(name.capacity()))
                .and_then(|bytes| bytes.checked_add(value_bytes))
                .assured("the values an arrival observed fit in memory");
        }
        bytes
    }
}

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
            arrival: 0,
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

    #[cfg(test)]
    fn side(&self, side: CorrelatorSide) -> &WaitingSide {
        match side {
            CorrelatorSide::Left => &self.left,
            CorrelatorSide::Right => &self.right,
        }
    }

    fn side_mut(&mut self, side: CorrelatorSide) -> &mut WaitingSide {
        match side {
            CorrelatorSide::Left => &mut self.left,
            CorrelatorSide::Right => &mut self.right,
        }
    }

    /// The storage of the indexes of waiting records: each side's keys and the lists of records
    /// under them, and the index of the materialized inputs they keep.
    pub(in crate::runtime) fn pending_storage_bytes(&self) -> u64 {
        let mut bytes =
            std_collection_memory::hash_set_bytes::<(usize, usize)>(self.waiting_inputs.capacity())
                .assured("the index of waiting input batches fits in memory");
        for side in [&self.left, &self.right] {
            let groups = std_collection_memory::hash_set_bytes::<(CorrelationKeyValue, KeyGroup)>(
                side.groups.capacity(),
            )
            .assured("the index of waiting keys fits in memory");
            bytes = bytes
                .checked_add(groups)
                .and_then(|bytes| {
                    bytes.checked_add(slots::<CorrelatorPendingMessage>(side.record_slots))
                })
                .assured("the storage of waiting records fits in memory");
        }
        bytes
    }

    pub(in crate::runtime) fn retained_side_input_bytes(&self) -> u64 {
        self.waiting_input_bytes
    }

    /// The bytes of the keys the waiting records wait under, each side's distinct keys counted once.
    pub(in crate::runtime) fn retained_key_bytes(&self) -> u64 {
        self.left
            .key_bytes
            .checked_add(self.right.key_bytes)
            .assured("the keys a node holds in memory fit in 64 bits")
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
            Some(line.hold(CorrelatorSideInputs::shared_bytes(&values)))
        } else {
            None
        };
        Arc::new(CorrelatorSideInputs { values, memory })
    }

    /// Counts `key`, read from a saved copy, in this state's memory before its record waits.
    pub(in crate::runtime) fn count_restored_key(&self, key: &CorrelationKeyValue) {
        if let Some(line) = &self.line {
            key.charge(line);
        }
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

    /// The records waiting on `side`, in the order they arrived.
    #[cfg(test)]
    pub(in crate::runtime) fn waiting(
        &self,
        side: CorrelatorSide,
    ) -> Vec<&CorrelatorPendingMessage> {
        self.side(side).in_arrival_order()
    }

    /// Every waiting record of both sides, in no particular order.
    pub(in crate::runtime) fn every_waiting(
        &self,
    ) -> impl Iterator<Item = &CorrelatorPendingMessage> {
        self.left
            .groups
            .values()
            .chain(self.right.groups.values())
            .flat_map(|group| &group.records)
    }

    /// How many records wait on both sides.
    pub(in crate::runtime) fn waiting_records(&self) -> usize {
        self.left
            .records
            .checked_add(self.right.records)
            .assured("records a node holds in memory are fewer than usize::MAX")
    }

    /// Whether one of the waiting records still owes its source an answer.
    pub(in crate::runtime) fn owes_an_answer(&self) -> bool {
        self.unanswered != 0
    }

    /// When the first waiting record times out, `max_time` after it arrived.
    pub(in crate::runtime) fn next_timeout(&self, max_time: Duration) -> Option<Timestamp> {
        self.every_waiting()
            .map(|pending| checked_add_duration_to_timestamp(pending.received_at, max_time))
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

    /// Settles what becomes of `incoming`, which arrived on `incoming_side` with `key`. When
    /// records of the other side wait under an equal key, `incoming` pairs with the earliest or the
    /// latest of them, as `match_policy` says, and every other record of that key leaves with it
    /// and is acknowledged, since nothing else will pair it. Otherwise `incoming` waits under its
    /// key. Records waiting under other keys are not looked at.
    pub(in crate::runtime) fn correlate(
        &mut self,
        incoming_side: CorrelatorSide,
        match_policy: CorrelatorMatchPolicy,
        key: CorrelationKeyValue,
        incoming: CorrelatorPendingMessage,
    ) -> Option<(CorrelatorPendingMessage, CorrelatorPendingMessage)> {
        let opposite = incoming_side.opposite();
        let Some(mut matching) = self.side_mut(opposite).take(&key) else {
            self.wait_on(incoming_side, key, incoming);
            return None;
        };
        let selected_index = match match_policy {
            CorrelatorMatchPolicy::Earliest => 0,
            CorrelatorMatchPolicy::Latest => matching
                .len()
                .checked_sub(1)
                .verified("a side keeps a key only while a record waits under it"),
        };
        let selected = matching.remove(selected_index);
        self.stop_waiting(opposite, &selected);
        for duplicate in matching {
            self.stop_waiting(opposite, &duplicate);
            duplicate.message.acks.ack_success();
        }
        Some(match incoming_side {
            CorrelatorSide::Left => (incoming, selected),
            CorrelatorSide::Right => (selected, incoming),
        })
    }

    /// Makes `pending` wait on `side` under `key`, after every record waiting there.
    pub(in crate::runtime) fn wait_on(
        &mut self,
        side: CorrelatorSide,
        key: CorrelationKeyValue,
        mut pending: CorrelatorPendingMessage,
    ) {
        self.hold_inputs(&pending.materialized_state);
        if !pending.message.acks.is_empty() {
            self.unanswered = self
                .unanswered
                .checked_add(1)
                .assured("records a node holds in memory are fewer than usize::MAX");
        }
        let line = self.line.clone();
        let (waiting, held) = match side {
            CorrelatorSide::Left => (&mut self.left, &mut self.held_left),
            CorrelatorSide::Right => (&mut self.right, &mut self.held_right),
        };
        pending.arrival = waiting.next_arrival;
        waiting.next_arrival = waiting
            .next_arrival
            .checked_add(1)
            .assured("a branch side numbers fewer than 2^64 waiting records");
        waiting.records = waiting
            .records
            .checked_add(1)
            .assured("records a node holds in memory are fewer than usize::MAX");
        // A key that already waits is the one this record waits under, so a group keeps one copy
        // of its key, charged once, which the side's journal shares to show it.
        let entry = waiting.groups.entry(key);
        let key = entry.key().clone();
        pending.held = Some(held.hold(HeldCorrelatorRecord {
            row: pending.message.record.clone(),
            received_at: pending.received_at,
            key: key.clone(),
            materialized_state: pending.materialized_state.clone(),
        }));
        match entry {
            Entry::Occupied(mut entry) => {
                let records = &mut entry.get_mut().records;
                let slots_before = records.capacity();
                records.push(pending);
                waiting.record_slots = waiting
                    .record_slots
                    .checked_add(records.capacity())
                    .and_then(|slots| slots.checked_sub(slots_before))
                    .assured("a side counts the slots of every group it holds");
            }
            Entry::Vacant(entry) => {
                if let Some(line) = &line {
                    key.charge(line);
                }
                let key_bytes = key.state_allocation_bytes();
                waiting.key_bytes = waiting
                    .key_bytes
                    .checked_add(key_bytes)
                    .assured("the keys a node holds in memory fit in 64 bits");
                // Most keys see one record before their partner arrives, so a group starts with
                // only the slot its first record takes.
                let records = vec![pending];
                waiting.record_slots = waiting
                    .record_slots
                    .checked_add(records.capacity())
                    .assured("a side counts the slots of every group it holds");
                entry.insert(KeyGroup { records, key_bytes });
            }
        }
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
        for side in CorrelatorSide::BOTH {
            for pending in self.side_mut(side).take_timed_out(max_time, now) {
                self.stop_waiting(side, &pending);
                timed_out.push((side, pending.message));
            }
        }
        timed_out
    }

    /// Takes out every waiting record, left first, each side in the order its records arrived.
    pub(in crate::runtime) fn release_all(&mut self) -> Vec<CorrelatorPendingMessage> {
        let mut released = self.left.take_all();
        released.extend(self.right.take_all());
        self.held_left.clear();
        self.held_right.clear();
        self.waiting_inputs.clear();
        self.waiting_input_bytes = 0;
        self.unanswered = 0;
        released
    }
}
