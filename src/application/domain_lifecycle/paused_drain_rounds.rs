//! The rounds in which a paused domain drains, before the change that paused it applies and after.
//!
//! Layer: control plane.
//!
//! - **Owns.** Which round of the drain comes next, and what every node's newest reading has to show
//!   for a round to end.
//! - **Depends on.** The readings the nodes announce, and which processors the domain runs and the
//!   change ends.
//! - **Must not know.** How the nodes are asked, how long the drain may take, or what the change
//!   does.
//!
//! In the first round the domain's processor units run on, and it ends once the outcome of every
//! record is known. A window or a WASM guest can still start a result then, as time passes. So where
//! the domain runs one, they rest in the rounds that follow, and what they started before comes to
//! its end.
//!
//! No node sees work that is on its way to another one, and the nodes read at different times: a
//! result can leave a node before it reads and reach the next one after that one read. Two rounds in
//! a row settle it. If neither shows anything in motion, and every node's relays admitted the same
//! number of batches in both, nothing was in motion between them. A batch in motion at that moment
//! would sit on some node. Either it reached a relay there after the node's first reading began,
//! which the second one shows in the number, or the node had it in hand for the whole of the first.
//! Every unit rests by then, so nothing starts afterwards either.
//!
//! After the change one round is enough, because no rebuild follows that a result could run into.
//! The same rounds follow a step that failed before its change applied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use nervix_interconnect::{DomainDrainStatusEnvelope, PausedDrainStep};
use nervix_models::{ClusterNodeName, NodeRef};

use super::{PausedPart, PausedParts};

/// What one round of a paused domain's drain waits for on every node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PausedRound {
    /// The outcome of every record, while the domain's units run on.
    Release,
    /// The end of everything in motion, while the domain's units rest.
    Rest,
    /// The outcome of every record, once every node applied the change. The units rest, because until
    /// then another node can still run the relays of the graph that ends.
    AfterChange,
}

/// What a round of a paused domain's drain ended with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PausedRoundEnd {
    /// The outcome of every record is known.
    Released,
    /// Nothing is in motion on any node, whose relays had admitted this many batches.
    Still {
        relay_admissions: BTreeMap<ClusterNodeName, u64>,
    },
    /// Nothing is in motion on any node but records that wait for a state on `REQUIRED WAIT`. A
    /// result that a resting unit left can be the state they wait for.
    AwaitsState,
}

impl PausedRound {
    /// The step of the drain that the nodes are asked for.
    pub(super) fn step(self) -> PausedDrainStep {
        match self {
            Self::Release => PausedDrainStep::Release,
            Self::Rest | Self::AfterChange => PausedDrainStep::Rest,
        }
    }

    /// Whether a node's newest reading shows nothing that the round waits for.
    pub(super) fn is_done_by(self, part: &PausedPart) -> bool {
        match part {
            PausedPart::Read(status) => self.is_done_with(status),
            PausedPart::Awaited | PausedPart::Unanswered => false,
        }
    }

    fn is_done_with(self, status: &DomainDrainStatusEnvelope) -> bool {
        match self {
            Self::Release => status.is_drained(),
            Self::Rest => status.is_still(),
            Self::AfterChange => status.is_drained() || status.is_still(),
        }
    }

    /// What the newest readings of all nodes say together, or nothing while the round goes on.
    pub(super) fn end(self, parts: &PausedParts) -> Option<PausedRoundEnd> {
        let mut relay_admissions = BTreeMap::new();
        let mut awaits_state = false;
        for (node, part) in parts {
            let PausedPart::Read(status) = part else {
                return None;
            };
            if !self.is_done_with(status) {
                return None;
            }
            awaits_state |= !status.is_drained();
            if let Some(rest) = &status.rest {
                relay_admissions.insert(node.clone(), rest.relay_admissions);
            }
        }
        if awaits_state {
            return Some(PausedRoundEnd::AwaitsState);
        }
        match self {
            Self::Release | Self::AfterChange => Some(PausedRoundEnd::Released),
            Self::Rest => Some(PausedRoundEnd::Still { relay_admissions }),
        }
    }
}

/// Decides the rounds of one paused domain's drain.
#[derive(Debug)]
pub(super) struct PausedDrainRounds {
    first: PausedRound,
    /// Whether the units have to rest before the drain ends: a change follows it, and the domain
    /// runs a processor that starts results as time passes.
    ends_at_rest: bool,
    /// Whether the change ends the state of such a processor. Nothing goes on from that state, so
    /// its units send what falls due in them until they end, and two rounds can always differ.
    ends_such_a_processor: bool,
    /// What each node's relays had admitted when the previous round of rest ended.
    earlier: Option<BTreeMap<ClusterNodeName, u64>>,
}

impl PausedDrainRounds {
    /// The rounds before a change to a domain that runs `processors`, among them those of `ending`,
    /// whose state the change ends.
    pub(super) fn before_change<'a>(
        processors: impl IntoIterator<Item = &'a NodeRef>,
        ending: &[NodeRef],
    ) -> Self {
        let mut ends_at_rest = false;
        for processor in processors {
            ends_at_rest |= processor.kind.starts_results_in_time();
        }
        let mut ends_such_a_processor = false;
        for processor in ending {
            ends_such_a_processor |= processor.kind.starts_results_in_time();
        }
        Self {
            first: PausedRound::Release,
            ends_at_rest,
            ends_such_a_processor,
            earlier: None,
        }
    }

    /// The rounds once the change applied, or once the step that needed the pause failed. The domain
    /// runs on after them.
    pub(super) fn after_change() -> Self {
        Self {
            first: PausedRound::AfterChange,
            ends_at_rest: false,
            ends_such_a_processor: false,
            earlier: None,
        }
    }

    /// The round the drain begins with.
    pub(super) fn first(&self) -> PausedRound {
        self.first
    }

    /// The round that follows the one that ended with `ended`, or nothing once the drain is over.
    ///
    /// Units that run on can bring the state that waiting records need. After the change that is safe
    /// once a round ended, because every node announced a reading then, and so applied the change.
    pub(super) fn after(&mut self, ended: PausedRoundEnd) -> Option<PausedRound> {
        match ended {
            PausedRoundEnd::Released => self.ends_at_rest.then_some(PausedRound::Rest),
            PausedRoundEnd::AwaitsState => {
                self.earlier = None;
                Some(PausedRound::Release)
            }
            PausedRoundEnd::Still { relay_admissions } => {
                if self.ends_such_a_processor || self.earlier.as_ref() == Some(&relay_admissions) {
                    return None;
                }
                self.earlier = Some(relay_admissions);
                Some(PausedRound::Rest)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_interconnect::DomainRestEnvelope;
    use nervix_models::ModelKind;

    use super::{super::super::test_fixtures::named, *};

    /// What a node announces while its units rest: `graph_work` in hand, `unparked` records without
    /// an outcome, `parked` ones that wait for a state, and `admitted` batches in all.
    fn resting(graph_work: u64, unparked: u64, parked: u64, admitted: u64) -> PausedPart {
        PausedPart::Read(DomainDrainStatusEnvelope {
            active_ingestors: 0,
            active_generators: 0,
            outstanding_acks: unparked + parked,
            buffered_emitter_messages: 0,
            emitter_publishing: Vec::new(),
            rest: Some(DomainRestEnvelope {
                graph_work,
                unparked_acks: unparked,
                relay_admissions: admitted,
            }),
        })
    }

    fn parts(first: PausedPart, second: PausedPart) -> PausedParts {
        PausedParts::from([(named("node-1"), first), (named("node-2"), second)])
    }

    fn still(first: u64, second: u64) -> PausedRoundEnd {
        PausedRoundEnd::Still {
            relay_admissions: BTreeMap::from([(named("node-1"), first), (named("node-2"), second)]),
        }
    }

    fn processor(kind: ModelKind, name: &str) -> NodeRef {
        NodeRef::new(kind, named::<nervix_models::ModelName>(name))
    }

    /// A round of rest goes on while any node has work in hand or a record in motion, and until every
    /// node announced a reading. Afterwards it says what the relays had admitted.
    #[test]
    fn a_round_of_rest_ends_once_nothing_moves_on_any_node() {
        let round = PausedRound::Rest;
        for moving in [
            resting(1, 0, 0, 8),
            resting(0, 1, 0, 8),
            resting(0, 1, 1, 8),
            PausedPart::Awaited,
            PausedPart::Unanswered,
        ] {
            assert_eq!(round.end(&parts(resting(0, 0, 0, 5), moving)), None);
        }
        assert_eq!(
            round.end(&parts(resting(0, 0, 0, 5), resting(0, 0, 0, 8))),
            Some(still(5, 8))
        );
    }

    /// Records that only wait for a state are nothing in motion. They are told apart from a domain
    /// that is still, because the state can be a result that a resting unit left.
    #[test]
    fn a_round_of_rest_tells_records_that_wait_for_a_state_apart() {
        assert_eq!(
            PausedRound::Rest.end(&parts(resting(0, 0, 2, 5), resting(0, 0, 0, 8))),
            Some(PausedRoundEnd::AwaitsState)
        );
        assert_eq!(
            PausedRound::Rest.end(&parts(resting(0, 0, 2, 5), resting(1, 0, 0, 8))),
            None
        );
    }

    /// While the units run on, and after the change applied, the outcome of every record is all a
    /// round waits for.
    #[test]
    fn the_other_rounds_end_with_the_outcome_of_every_record() {
        for round in [PausedRound::Release, PausedRound::AfterChange] {
            assert_eq!(
                round.end(&parts(resting(0, 1, 0, 5), resting(0, 0, 0, 8))),
                None
            );
            assert_eq!(
                round.end(&parts(resting(3, 0, 0, 5), resting(0, 0, 0, 8))),
                Some(PausedRoundEnd::Released)
            );
        }
    }

    /// Units that run on can still bring the state a record waits for, so their round goes on. Units
    /// that rest after the change can't, so theirs ends and says so.
    #[test]
    fn a_round_after_the_change_does_not_wait_for_a_state_that_resting_units_leave() {
        let waiting = parts(resting(0, 0, 1, 5), resting(0, 0, 0, 8));
        assert_eq!(PausedRound::Release.end(&waiting), None);
        assert_eq!(
            PausedRound::AfterChange.end(&waiting),
            Some(PausedRoundEnd::AwaitsState)
        );
        assert_eq!(
            PausedRound::AfterChange.end(&parts(resting(0, 0, 1, 5), resting(0, 1, 0, 8))),
            None
        );
    }

    /// Without a window or a WASM guest nothing starts as time passes, so the first round is the
    /// only one, as it always was.
    #[test]
    fn a_domain_that_starts_nothing_in_time_drains_in_one_round() {
        let reorderer = processor(ModelKind::Reorderer, "sorted");
        let mut rounds =
            PausedDrainRounds::before_change([&reorderer], std::slice::from_ref(&reorderer));
        assert_eq!(rounds.first(), PausedRound::Release);
        assert_eq!(rounds.after(PausedRoundEnd::Released), None);
    }

    /// No rebuild follows once the change applied, so the outcome of every record ends the drain.
    #[test]
    fn a_drain_after_the_change_ends_with_the_outcome_of_every_record() {
        let mut rounds = PausedDrainRounds::after_change();
        assert_eq!(rounds.first(), PausedRound::AfterChange);
        assert_eq!(rounds.after(PausedRoundEnd::Released), None);
    }

    /// A new leader can find records in a pause whose step failed before its change applied. If they
    /// wait for a result that a resting window leaves, only a window that runs on ends the wait.
    #[test]
    fn a_drain_after_the_change_lets_the_units_run_on_for_records_that_wait_for_a_state() {
        let mut rounds = PausedDrainRounds::after_change();
        assert_eq!(
            rounds.after(PausedRoundEnd::AwaitsState),
            Some(PausedRound::Release)
        );
        assert_eq!(rounds.after(PausedRoundEnd::Released), None);
    }

    /// The units rest until two rounds in a row saw the same admissions on every node.
    #[test]
    fn a_domain_with_a_window_rests_until_two_rounds_agree() {
        let window = processor(ModelKind::WindowProcessor, "totals");
        let mut rounds = PausedDrainRounds::before_change([&window], &[]);
        assert_eq!(
            rounds.after(PausedRoundEnd::Released),
            Some(PausedRound::Rest)
        );
        assert_eq!(rounds.after(still(5, 8)), Some(PausedRound::Rest));
        assert_eq!(rounds.after(still(5, 9)), Some(PausedRound::Rest));
        assert_eq!(rounds.after(still(6, 9)), Some(PausedRound::Rest));
        assert_eq!(rounds.after(still(6, 9)), None);
    }

    /// Records that wait for a state let the units run on again, and what an earlier round of rest
    /// saw counts no more after that.
    #[test]
    fn records_that_wait_for_a_state_let_the_units_run_on_again() {
        let guest = processor(ModelKind::WasmProcessor, "scored");
        let mut rounds = PausedDrainRounds::before_change([&guest], &[]);
        assert_eq!(
            rounds.after(PausedRoundEnd::Released),
            Some(PausedRound::Rest)
        );
        assert_eq!(rounds.after(still(5, 8)), Some(PausedRound::Rest));
        assert_eq!(
            rounds.after(PausedRoundEnd::AwaitsState),
            Some(PausedRound::Release)
        );
        assert_eq!(
            rounds.after(PausedRoundEnd::Released),
            Some(PausedRound::Rest)
        );
        assert_eq!(rounds.after(still(5, 8)), Some(PausedRound::Rest));
        assert_eq!(rounds.after(still(5, 8)), None);
    }

    /// A window that ends with the change sends what falls due in it until then, so the drain can't
    /// wait for two equal rounds. The other units rested in the one it ran.
    #[test]
    fn a_window_that_ends_with_the_change_needs_one_round_of_rest() {
        let ending = processor(ModelKind::WindowProcessor, "totals");
        let going_on = processor(ModelKind::WindowProcessor, "peaks");
        let mut rounds =
            PausedDrainRounds::before_change([&ending, &going_on], std::slice::from_ref(&ending));
        assert_eq!(
            rounds.after(PausedRoundEnd::Released),
            Some(PausedRound::Rest)
        );
        assert_eq!(rounds.after(still(5, 8)), None);
    }
}
