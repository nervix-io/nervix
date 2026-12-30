//! Retain prepared payloads and resolve answers against their exact source membership.
//!
//! Layer: data plane.
//! - **Owns.** Payload bytes and member positions between attempts, stable packing order,
//!   remapping after carriers leave, attempt-local record identity, and observation lifetimes.
//! - **Depends on.** The role's prepared content, observation handle and source positions.
//! - **Must not know.** Which connector takes a payload, what its terminal answer means to the
//!   role, or how it confirms source work or routes result rows.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroUsize};

use arch_into::ArchInto as _;
use meticulous::OptionExt as _;
use nervix_models::Timestamp;

use super::internal_batch::{MemberPosition, RetainedBatchPayloads};

/// The role's counters and lifetime guard for retained and in-flight work.
/// Each scope releases its own contribution when it drops.
pub(super) trait PayloadObservation: Sized {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "starts a contribution to the role-local work counters"
        )
    )]
    fn scope(&self) -> Self;
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "withdraws this work scope from the role-local counters"
        )
    )]
    fn clear(&mut self);
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "counts the prepared members and content the store just took"
        )
    )]
    fn retained(&mut self, members: u64, bytes: u64);
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "withdraws the prepared members and content the store just released"
        )
    )]
    fn released(&mut self, members: u64, bytes: u64);
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "counts the members in this attempt until its scope drops"
        )
    )]
    fn in_flight(&mut self, members: u64);
}

/// A destination answer that cannot identify one previously unanswered payload in the attempt.
pub(super) enum InvalidPayloadAnswer {
    Unknown { record: usize },
    Repeated { record: usize },
}

/// One part of a retained payload the role divides: how many of the payload's members it carries,
/// following the members of the parts before it, and what every attempt uses for it.
pub(super) struct PayloadPart<Content> {
    pub(super) members: NonZeroUsize,
    pub(super) content: Content,
}

/// Why a division of a payload an attempt handed over breaks its contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InvalidPayloadDivision {
    /// The division names a record the attempt did not hand over.
    Unknown { record: usize },
    /// It divides the payload into fewer than two parts, so no part carries fewer members.
    TooFewParts { parts: usize },
    /// Its parts do not carry the payload's `divided` members, each once.
    Members { divided: usize },
}

/// A division of the payload an attempt handed over as one record, checked against that payload.
pub(super) struct CheckedDivision<Content> {
    first_member: MemberPosition,
    parts: Vec<PayloadPart<Content>>,
}

/// Tracks which payloads have an answer in one attempt, before any retained payload changes.
pub(super) struct AttemptAnswers {
    answered: Vec<bool>,
}

impl AttemptAnswers {
    pub(super) fn new(records: usize) -> Self {
        Self {
            answered: vec![false; records],
        }
    }

    #[inline]
    pub(super) fn record(&mut self, record: usize) -> Result<(), InvalidPayloadAnswer> {
        let Some(slot) = self.answered.get_mut(record) else {
            return Err(InvalidPayloadAnswer::Unknown { record });
        };
        if *slot {
            return Err(InvalidPayloadAnswer::Repeated { record });
        }
        *slot = true;
        Ok(())
    }
}

/// What a payload keeps between attempts, and how much of it each attempt copies.
pub(super) trait RetainedContent {
    /// Content bytes retained for another write, before driver framing or compression.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "payload ownership transitions read the retained content length without \
                      allocation or synchronization"
        )
    )]
    fn prepared_bytes(&self) -> usize;

    /// The bytes one attempt copies of the content and nobody else counts, which the attempt holds
    /// beside the retained content. Content the attempt shares or only reads copies nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each attempt adds up the lengths of what it copies without allocation or \
                      synchronization"
        )
    )]
    fn copied_bytes(&self) -> usize {
        self.prepared_bytes()
    }
}

/// What a prepared payload hands the role on every attempt, prepared once and written unchanged.
pub(super) trait PreparedContent: RetainedContent {
    /// The value one attempt uses for the payload.
    type Written;

    /// Builds the attempt's value for this payload under its attempt-local `index`, retaining
    /// the original content until the role settles it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, index: usize, occurred_at: Timestamp) -> Self::Written;
}

/// A prepared payload and the source rows it represents, retained until a terminal answer.
#[derive(Debug)]
pub(super) struct PreparedPayload<Content> {
    /// The source rows the payload carries, in packing order. A payload carries at least one.
    pub(super) members: Vec<MemberPosition>,
    /// The execution time of the batch the first member came from, which the external attempt uses
    /// for the payload. The role can use each member's own time when settling it.
    pub(super) occurred_at: Timestamp,
    /// What every attempt uses for the payload.
    pub(super) content: Content,
}

impl<Content: RetainedContent> PreparedPayload<Content> {
    fn observe_retained(&self, work: &mut impl PayloadObservation) {
        work.retained(
            self.members.len().arch_into(),
            self.content.prepared_bytes().arch_into(),
        );
    }

    /// The bytes the payload holds of its own, as its content prepared them.
    fn held_bytes(&self) -> u64 {
        self.content.prepared_bytes().arch_into()
    }

    fn observe_released(&self, work: &mut impl PayloadObservation) {
        work.released(
            self.members.len().arch_into(),
            self.content.prepared_bytes().arch_into(),
        );
    }

    fn first_member(&self) -> MemberPosition {
        *self
            .members
            .first()
            .assured("a payload is prepared only from a candidate with at least one member")
    }
}

impl<Content: PreparedContent> PreparedPayload<Content> {
    /// The value one attempt uses for this payload.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, index: usize) -> Content::Written {
        self.content.written(index, self.occurred_at)
    }
}

/// The payloads prepared for a role and not yet answered for, in packing order.
///
/// Payloads are keyed by their first member. No two payloads share a member, and every member of a
/// payload follows the members of the payloads packed before it, so their first members order them
/// the way they were packed. A retry therefore writes the retained payloads in their own order and
/// before any payload packed after them.
#[derive(Debug)]
pub(super) struct RetainedPayloads<Content, Work> {
    retained: BTreeMap<MemberPosition, PreparedPayload<Content>>,
    /// Production stores retain their task's metric handle; pure harness stores need no observer.
    observations: Option<Work>,
    /// What the retained payloads hold of their own, in the node's line for the role that
    /// prepared them, for a store its owner reports to the node's held memory.
    held: Option<nervix_execution::HeldBytes>,
}

impl<Content, Work> Default for RetainedPayloads<Content, Work> {
    fn default() -> Self {
        Self {
            retained: BTreeMap::new(),
            observations: None,
            held: None,
        }
    }
}

/// The values one attempt uses for the retained payloads, and which payload each carries.
pub(super) struct PreparedWrite<Written, Work> {
    pub(super) records: Vec<Written>,
    pub(super) payloads: WrittenPayloads<Work>,
}

/// The payload each record of one write carries, by the record's identity.
pub(super) struct WrittenPayloads<Work> {
    first_members: Vec<MemberPosition>,
    /// This write owns its in-flight contribution through answers, errors and cancellation.
    _in_flight: Option<Work>,
    /// What the write's records copied from the retained payloads. The copies count until the write
    /// is answered, because nothing tells the host when a driver gives a record's bytes back.
    _copied: Option<nervix_execution::HeldBytes>,
}

impl<Content: RetainedContent, Work: PayloadObservation> RetainedPayloads<Content, Work> {
    pub(super) fn with_observations(work: Work) -> Self {
        Self {
            retained: BTreeMap::new(),
            observations: Some(work),
            held: None,
        }
    }

    /// Report what this store's payloads hold of their own to `line` of the node's held memory,
    /// from now until each payload leaves the store.
    pub(super) fn held_in(mut self, line: &nervix_execution::HeldLine) -> Self {
        let bytes = self
            .retained
            .values()
            .map(PreparedPayload::held_bytes)
            .fold(0_u64, |sum, bytes| {
                sum.checked_add(bytes)
                    .assured("payloads this store holds in memory fit in u64")
            });
        self.held = Some(line.hold(bytes));
        self
    }

    /// `payload` entered the store.
    fn held_retained(&mut self, payload: &PreparedPayload<Content>) {
        if let Some(held) = &mut self.held {
            held.resize(
                held.bytes()
                    .checked_add(payload.held_bytes())
                    .assured("payloads this store holds in memory fit in u64"),
            );
        }
    }

    /// `payload` left the store.
    fn held_released(&mut self, payload: &PreparedPayload<Content>) {
        if let Some(held) = &mut self.held {
            held.resize(
                held.bytes()
                    .checked_sub(payload.held_bytes())
                    .verified("the payload's unchanged bytes were added when it entered the store"),
            );
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.retained.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.retained.clear();
        if let Some(work) = &mut self.observations {
            work.clear();
        }
        if let Some(held) = &mut self.held {
            held.resize(0);
        }
    }

    /// Extends `taken`, one flag for each buffered batch, to every batch a retained payload carries
    /// rows of, whenever the payload carries rows of a batch already taken: a payload is written
    /// again with exactly the members it was first written with, so it leaves the buffer whole.
    /// Answers whether it took any further batch.
    pub(super) fn spread_over_members(&self, taken: &mut [bool]) -> bool {
        let mut spread = false;
        for payload in self.retained.values() {
            let mut carries_taken = false;
            for member in &payload.members {
                let member_taken = taken
                    .get(member.batch_index)
                    .verified("retained members name batches in the buffer they were packed from");
                carries_taken |= *member_taken;
            }
            if !carries_taken {
                continue;
            }
            for member in &payload.members {
                let member_taken = taken
                    .get_mut(member.batch_index)
                    .verified("retained members name batches in the buffer they were packed from");
                if !*member_taken {
                    *member_taken = true;
                    spread = true;
                }
            }
        }
        spread
    }

    /// Rebinds private storage positions after carriers leave the buffer. Every carrier of a
    /// payload leaves with it: branch retirement removes a whole source branch, which every
    /// production payload stays inside, and a give-up removes every carrier of a payload it gives
    /// up. Contents and execution time move unchanged; no request is prepared or encoded here.
    pub(super) async fn remap_batches(&mut self, positions: &[Option<usize>]) {
        // The iterator owns the payloads still being moved. Its observation leaves with it if
        // this future is cancelled; the store separately owns the survivors already inserted.
        let mut moving_work = self.observations.take();
        if let Some(work) = &moving_work {
            self.observations = Some(work.scope());
        }
        // Every payload leaves the store's count with the move, and a survivor enters it again as
        // it is inserted, so a cancelled move counts only what the store holds again.
        if let Some(held) = &mut self.held {
            held.resize(0);
        }
        for mut payload in std::mem::take(&mut self.retained).into_values() {
            nervix_primitives::task::consume_budget().await;
            let keep = positions
                .get(payload.first_member().batch_index)
                .verified("retained members name batches in the buffer being compacted")
                .is_some();
            for member in &mut payload.members {
                let position = positions
                    .get(member.batch_index)
                    .verified("retained members name batches in the buffer being compacted");
                if keep {
                    member.batch_index = position
                        .verified("every carrier of a payload leaves the buffer together with it");
                } else {
                    position
                        .is_none()
                        .then_some(())
                        .verified("every carrier of a payload leaves the buffer together with it");
                }
            }
            if let Some(work) = &mut moving_work {
                payload.observe_released(work);
            }
            if keep {
                if let Some(work) = &mut self.observations {
                    payload.observe_retained(work);
                }
                self.held_retained(&payload);
                self.retained.insert(payload.first_member(), payload);
            }
        }
    }

    /// Retains the payload after the role marks its members at their original positions.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a role records preparation at its own row boundary")
    )]
    pub(super) fn retain_with<E>(
        &mut self,
        payload: PreparedPayload<Content>,
        mut mark_prepared: impl FnMut(MemberPosition) -> error_stack::Result<(), E>,
    ) -> error_stack::Result<(), E> {
        for member in &payload.members {
            mark_prepared(*member)?;
        }
        if let Some(work) = &mut self.observations {
            payload.observe_retained(work);
        }
        self.held_retained(&payload);
        self.retained.insert(payload.first_member(), payload);
        Ok(())
    }

    /// An attempt of the first `limit` retained payloads, in packing order, each handed on as the
    /// value `write` builds for it under its attempt-local index.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a role builds its own value from each retained payload; \
                                   local callback bodies remain checked")
    )]
    pub(super) fn attempt<'a, Written>(
        &'a self,
        limit: NonZeroUsize,
        mut write: impl FnMut(usize, &'a PreparedPayload<Content>) -> Written,
    ) -> PreparedWrite<Written, Work> {
        let payloads = self.retained.len().min(limit.get());
        let mut records = Vec::with_capacity(payloads);
        let mut first_members = Vec::with_capacity(payloads);
        let mut messages = 0_u64;
        let mut copied = 0_u64;
        for (first_member, payload) in self.retained.iter().take(payloads) {
            records.push(write(records.len(), payload));
            first_members.push(*first_member);
            copied = copied
                .checked_add(payload.content.copied_bytes().arch_into())
                .assured(
                    "the payloads one write copies are retained in memory, so they fit in u64",
                );
            messages = messages
                .checked_add(payload.members.len().arch_into())
                .assured("one write counts source memberships already retained in memory");
        }
        PreparedWrite {
            records,
            payloads: WrittenPayloads {
                first_members,
                _in_flight: self.in_flight(messages),
                _copied: self.copied(copied),
            },
        }
    }

    /// Counts the `bytes` an attempt copied from the retained payloads where the payloads count.
    fn copied(&self, bytes: u64) -> Option<nervix_execution::HeldBytes> {
        let retained = self.held.as_ref()?;
        Some(retained.line().hold(bytes))
    }

    /// The contribution of an attempt carrying `messages` source rows.
    fn in_flight(&self, messages: u64) -> Option<Work> {
        let work = self.observations.as_ref()?;
        let mut write = work.scope();
        write.in_flight(messages);
        Some(write)
    }

    /// Looks up the retained payload a write index identified.
    pub(super) fn payload_at(
        &self,
        written: &WrittenPayloads<Work>,
        index: usize,
    ) -> Option<&PreparedPayload<Content>> {
        let first_member = written.first_members.get(index)?;
        let payload = self.retained.get(first_member).verified(
            "the write was built from the retained payloads, and an unanswered payload stays \
             retained",
        );
        Some(payload)
    }

    /// Checks `parts` as the division of the payload the attempt `written` handed over as `record`:
    /// at least two parts that, run by run and in order, carry every member of the payload once.
    pub(super) fn check_division(
        &self,
        written: &WrittenPayloads<Work>,
        record: usize,
        parts: Vec<PayloadPart<Content>>,
    ) -> Result<CheckedDivision<Content>, InvalidPayloadDivision> {
        let Some(first_member) = written.first_members.get(record) else {
            return Err(InvalidPayloadDivision::Unknown { record });
        };
        let payload = self.retained.get(first_member).verified(
            "the write was built from the retained payloads, and an unanswered payload stays \
             retained",
        );
        if parts.len() < 2 {
            return Err(InvalidPayloadDivision::TooFewParts { parts: parts.len() });
        }
        let divided = payload.members.len();
        let mut remaining = divided;
        for part in &parts {
            let Some(left) = remaining.checked_sub(part.members.get()) else {
                return Err(InvalidPayloadDivision::Members { divided });
            };
            remaining = left;
        }
        if remaining != 0 {
            return Err(InvalidPayloadDivision::Members { divided });
        }
        Ok(CheckedDivision {
            first_member: *first_member,
            parts,
        })
    }

    /// Replaces the payload `division` was checked against with its parts. Each part keeps the
    /// payload's execution time and carries its run of the payload's members, which stay prepared,
    /// so the parts take the payload's place in packing order, ahead of every payload packed after
    /// it.
    pub(super) fn divide(&mut self, division: CheckedDivision<Content>) {
        let CheckedDivision {
            first_member,
            parts,
        } = division;
        let payload = self.retained.remove(&first_member).verified(
            "a division is checked against a retained payload and applied before the store \
             changes again",
        );
        if let Some(work) = &mut self.observations {
            payload.observe_released(work);
        }
        self.held_released(&payload);
        let PreparedPayload {
            members,
            occurred_at,
            ..
        } = payload;
        let mut members = members.into_iter();
        for PayloadPart {
            members: count,
            content,
        } in parts
        {
            let part = PreparedPayload {
                members: members.by_ref().take(count.get()).collect(),
                occurred_at,
                content,
            };
            if let Some(work) = &mut self.observations {
                part.observe_retained(work);
            }
            self.held_retained(&part);
            self.retained.insert(part.first_member(), part);
        }
    }

    /// Removes one answered payload, yielding the members that answer covers.
    pub(super) fn take_answered(
        &mut self,
        written: &WrittenPayloads<Work>,
        index: usize,
    ) -> PreparedPayload<Content> {
        let first_member = written.first_members.get(index).verified(
            "answer validation admits only records the write handed over, each answered once",
        );
        let payload = self.retained.remove(first_member).verified(
            "the write was built from the retained payloads, and an answered payload leaves them \
             only here, once",
        );
        if let Some(work) = &mut self.observations {
            payload.observe_released(work);
        }
        self.held_released(&payload);
        payload
    }
}

impl<Content: PreparedContent, Work: PayloadObservation> RetainedPayloads<Content, Work> {
    /// One record for every retained payload, in packing order, each carrying what its payload
    /// was prepared with.
    pub(super) fn next_write(&self) -> PreparedWrite<Content::Written, Work> {
        self.attempt(NonZeroUsize::MAX, |index, payload| payload.written(index))
    }

    /// An attempt containing the first retained payload alone, for a role settling each answer
    /// before sending the next payload. Absent when no payload is retained.
    pub(super) fn next_payload_write(&self) -> Option<PreparedWrite<Content::Written, Work>> {
        if self.is_empty() {
            return None;
        }
        Some(self.attempt(NonZeroUsize::MIN, |index, payload| payload.written(index)))
    }
}

impl<Work> WrittenPayloads<Work> {
    pub(super) fn record_count(&self) -> usize {
        self.first_members.len()
    }

    /// A prefix checked and settled while the caller still needs to identify the request that
    /// ended the write. The original write continues to own its in-flight observation and to count
    /// what its records copied.
    pub(super) fn prefix(&self, record: usize) -> Self {
        Self {
            first_members: self.first_members[..record].to_vec(),
            _in_flight: None,
            _copied: None,
        }
    }

    /// The records of this write before `record`, which are all a write that ended by dividing
    /// `record` answers for.
    pub(super) fn before(mut self, record: usize) -> Self {
        self.first_members.truncate(record);
        self
    }
}

impl<Content, Work> RetainedBatchPayloads for RetainedPayloads<Content, Work>
where
    Content: RetainedContent + Send,
    Work: PayloadObservation + Send,
{
    fn spread_over_members(&self, taken: &mut [bool]) -> bool {
        RetainedPayloads::spread_over_members(self, taken)
    }

    async fn remap_batches(&mut self, positions: &[Option<usize>]) {
        RetainedPayloads::remap_batches(self, positions).await;
    }
}
