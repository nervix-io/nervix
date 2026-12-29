//! What a WASM state reset keeps waiting in the processor unit it reaches.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which keys a reset covers in its unit at each step of the reset; the input and the
//!   claim reports of those keys that reach the unit meanwhile, with their order and their bound;
//!   and whether that input waits, runs or is refused.
//! - **Depends on.** The unit's running steps, its prepared reset and its reset fence, the gate the
//!   reset keeps closed for the unit, and the unit's input and claim reports.
//! - **Must not know.** How a guest is replaced, how a key moves between units, how input is
//!   dispatched, or who asked for the reset.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::entity_gate::WasmStateResetGate;

/// Why a unit refuses input of a reset's scope while nobody goes on with the reset.
pub(super) const RESET_STOPPED: &str = "WASM guest-state reset is not ready for this branch";

/// The keys a WASM state reset covers in its unit during one turn of the unit's loop.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct ResetCover {
    /// The scope whose branches the reset's preparation is stopping and building anew.
    preparing: Option<WasmStateResetScope>,
    /// The scope the unit prepared, until it commits or aborts the reset.
    prepared: Option<WasmStateResetScope>,
    /// The scope behind the reset's fence, from the end of the preparation until the reset is ready.
    fenced: Option<WasmStateResetScope>,
}

impl ResetCover {
    pub(super) fn of(
        steps: &UnitSteps,
        prepared: Option<&PreparedWasmStateReset>,
        fence: Option<&WasmStateResetFence>,
    ) -> Self {
        let prepared = match prepared {
            Some(reset) => reset.uncommitted_scope(),
            None => None,
        };
        Self {
            preparing: steps.reset_scope(),
            prepared,
            fenced: fence.map(WasmStateResetFence::scope),
        }
    }

    /// The scope whose guest state the reset is replacing: from the start of its preparation until
    /// the unit commits or aborts it, the unit takes none of these keys in and gives none away.
    pub(super) fn replaced(self) -> Option<WasmStateResetScope> {
        self.preparing.or(self.prepared)
    }

    /// The scope behind the reset's fence, if it is up.
    pub(super) fn fenced(self) -> Option<WasmStateResetScope> {
        self.fenced
    }

    /// Whether the reset is replacing the guest state of the key that `claim` reports on. State the
    /// claim brings can be older than the reset, so the report waits until the reset let go of the
    /// key, and is judged by what the unit keeps for the key then.
    pub(super) fn holds_claim(self, claim: &ClaimProgress) -> bool {
        let Some(scope) = self.replaced() else {
            return false;
        };
        let Some(key) = claim.key() else {
            return false;
        };
        scope.contains(Some(&key.fingerprint()))
    }

    /// Whether the reset covers nothing in the unit.
    fn is_open(self) -> bool {
        self == Self::default()
    }
}

/// What the unit knows of the gate that the reset keeps closed for it.
#[derive(Default)]
enum ResetGate {
    /// The unit has yet to look for the gate: the reset just reached it, or the gate it knew opened.
    #[default]
    Unknown,
    /// The reset goes on while this gate is closed.
    Closed(WasmStateResetGate),
    /// The unit does not wait for the reset. No gate of it is closed, so it stopped before it was
    /// ready and only the same request asked for again goes on with it, or the unit ends first.
    Unawaited,
}

/// What happens to input that reaches the unit now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InputFate {
    Runs,
    Waits,
    Refused,
}

/// Work of the unit that waits for a reset, and work that a reset let go of. The unit takes the
/// latter again, in its order.
struct Backlog<T> {
    waiting: VecDeque<T>,
    due: VecDeque<T>,
}

impl<T> Default for Backlog<T> {
    fn default() -> Self {
        Self {
            waiting: VecDeque::new(),
            due: VecDeque::new(),
        }
    }
}

impl<T> Backlog<T> {
    /// Makes everything that waits due. It goes ahead of what is due already: the unit takes what is
    /// due in its order, so what a next reset kept of it is older than the rest.
    fn let_go(&mut self) {
        if self.waiting.is_empty() {
            return;
        }
        self.waiting.append(&mut self.due);
        std::mem::swap(&mut self.waiting, &mut self.due);
    }
}

/// The input and the claim reports of a unit that wait for a WASM state reset.
///
/// Input of a key the reset covers waits here from the start of the reset's preparation until the
/// reset is ready, and then runs in its key's new lifetime, once and in order. The reset's gate
/// holds back further input of its scope at the relays, so what waits here is what the relays took
/// in before. Sibling keys keep running meanwhile.
///
/// The unit takes everything a reset let go of again through its loop, one piece after another,
/// and what a next reset covers by then waits here again.
#[derive(Default)]
pub(super) struct ResetBacklog {
    gate: ResetGate,
    /// The scope whose guest state the reset was replacing one turn before.
    replaced: Option<WasmStateResetScope>,
    claims: Backlog<ClaimProgress>,
    input: Backlog<ProcessorBranchInput>,
}

impl ResetBacklog {
    /// Follows what the reset covers from one turn of the unit's loop to the next, and lets go of
    /// what it covers no longer. Returns whether the scope whose guest state it replaces changed.
    pub(super) fn follow(&mut self, cover: ResetCover) -> bool {
        let replaced = cover.replaced();
        let changed = self.replaced != replaced;
        self.replaced = replaced;
        if replaced.is_none() {
            self.claims.let_go();
        }
        if cover.is_open() {
            self.input.let_go();
            self.gate = ResetGate::Unknown;
        }
        changed
    }

    /// Notes that a reset reached the unit, for the first time or asked for again, behind a gate
    /// the unit has yet to look for.
    pub(super) fn reset_arrived(&mut self) {
        self.gate = ResetGate::Unknown;
    }

    /// Whether the unit has to look for the reset's gate, now or once the gate it knows opens.
    /// While the reset prepares, input of its scope waits for the preparation in any case.
    pub(super) fn watches_gate(&self, cover: ResetCover) -> bool {
        if cover.fenced.is_none() || cover.preparing.is_some() {
            return false;
        }
        match self.gate {
            ResetGate::Unknown | ResetGate::Closed(_) => true,
            ResetGate::Unawaited => false,
        }
    }

    /// Resolves once the unit has to look for the reset's gate.
    pub(super) async fn until_gate_opens(&self) {
        match &self.gate {
            ResetGate::Closed(gate) => gate.until_open().await,
            ResetGate::Unknown | ResetGate::Unawaited => {}
        }
    }

    /// Notes the closed gate the unit found: the reset goes on, and input of its scope waits.
    pub(super) fn found_gate(&mut self, gate: WasmStateResetGate) {
        self.gate = ResetGate::Closed(gate);
    }

    /// Notes that the unit waits for the reset no longer: it found no closed gate, so nobody goes on
    /// with the reset, or it ends first. Returns the input that waited. Kept here, it would hold up
    /// the relays, whose gate the same request has to close before it can finish the reset, or the
    /// change that ends the unit.
    pub(super) fn stop_waiting(&mut self) -> VecDeque<ProcessorBranchInput> {
        self.gate = ResetGate::Unawaited;
        std::mem::take(&mut self.input.waiting)
    }

    /// What happens to input of `key` that reaches the unit now.
    pub(super) fn fate_of(&self, cover: ResetCover, key: &Option<BranchKey>) -> InputFate {
        if cover.is_open() {
            return InputFate::Runs;
        }
        let key = key.as_ref().map(BranchKey::fingerprint);
        if let Some(scope) = cover.preparing
            && scope.contains(key.as_ref())
        {
            return InputFate::Waits;
        }
        let Some(scope) = cover.fenced else {
            return InputFate::Runs;
        };
        if !scope.contains(key.as_ref()) {
            return InputFate::Runs;
        }
        match self.gate {
            ResetGate::Unknown | ResetGate::Closed(_) => InputFate::Waits,
            ResetGate::Unawaited => InputFate::Refused,
        }
    }

    /// Passes on `input`, which just left its relay, unless input that a reset let go of has yet to
    /// run: then it runs after that.
    #[cfg(test)]
    pub(super) fn line_up(&mut self, input: ProcessorBranchInput) -> Option<ProcessorBranchInput> {
        if self.input.due.is_empty() {
            return Some(input);
        }
        self.input.due.push_back(input);
        None
    }

    /// Passes on `input` unless the reset covers its key.
    #[cfg(test)]
    pub(super) fn pass(
        &mut self,
        cover: ResetCover,
        input: ProcessorBranchInput,
    ) -> Option<ProcessorBranchInput> {
        match self.fate_of(cover, &input.batch.key) {
            InputFate::Runs => return Some(input),
            InputFate::Waits => self.input.waiting.push_back(input),
            InputFate::Refused => refuse_stopped(input),
        }
        None
    }

    /// Passes on input that a claim or a retired transition released, except what the reset covers.
    /// The unit took that in before any input of its key that waits here, so it waits ahead of it.
    #[cfg(test)]
    pub(super) fn pass_released(
        &mut self,
        cover: ResetCover,
        released: VecDeque<ProcessorBranchInput>,
    ) -> VecDeque<ProcessorBranchInput> {
        if cover.is_open() {
            return released;
        }
        let mut passed = VecDeque::with_capacity(released.len());
        // From the last to the first, so what goes to the front keeps its order there.
        for input in released.into_iter().rev() {
            match self.fate_of(cover, &input.batch.key) {
                InputFate::Runs => passed.push_front(input),
                InputFate::Waits => self.input.waiting.push_front(input),
                InputFate::Refused => refuse_stopped(input),
            }
        }
        passed
    }

    /// Whether the unit leaves further input in its relays: while it runs what a reset let go of, or
    /// while as much waits here as the relays keep for the unit.
    #[cfg(test)]
    pub(super) fn pauses_input(&self) -> bool {
        let capacity = match &self.gate {
            ResetGate::Closed(gate) => gate.capacity().max(1),
            ResetGate::Unknown | ResetGate::Unawaited => 1,
        };
        !self.input.due.is_empty() || self.input.waiting.len() >= capacity
    }

    /// Keeps `claim` until the reset let go of its key.
    pub(super) fn keep_claim(&mut self, claim: ClaimProgress) {
        self.claims.waiting.push_back(claim);
    }

    /// Whether the unit has a claim report to take that a reset let go of.
    pub(super) fn claim_is_due(&self) -> bool {
        !self.claims.due.is_empty()
    }

    pub(super) fn next_claim(&mut self) -> Option<ClaimProgress> {
        self.claims.due.pop_front()
    }

    /// Whether the unit has input to take that a reset let go of.
    #[cfg(test)]
    pub(super) fn input_is_due(&self) -> bool {
        !self.input.due.is_empty()
    }

    #[cfg(test)]
    pub(super) fn next_input(&mut self) -> Option<ProcessorBranchInput> {
        self.input.due.pop_front()
    }

    /// The input left here, for a unit that ends. Its claims end with it.
    #[cfg(test)]
    pub(super) fn into_input(self) -> impl Iterator<Item = ProcessorBranchInput> {
        let Backlog { waiting, due } = self.input;
        due.into_iter().chain(waiting)
    }
}

/// Refuses input of a scope whose reset stopped before it was ready: its source sends it again.
#[cfg(test)]
pub(super) fn refuse_stopped(input: ProcessorBranchInput) {
    input.return_to_source(RESET_STOPPED);
}

#[cfg(test)]
#[path = "reset_backlog_tests.rs"]
mod tests;
