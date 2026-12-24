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
//! A record can wait for what only the result of a resting unit brings: on `REQUIRED WAIT` for a
//! state, in a correlator for its partner, or in a WASM guest for the input it decides the record by.
//! One such record on any node sends the drain back to its first round at once, whatever else is
//! still in motion, because that can wait behind the record.
//!
//! Otherwise a round of rest ends once no window or guest has anything in hand to make a result from,
//! and the outcome of every record is known again, the results among them. It can miss a result,
//! because a window answers for the rows it takes in before it starts a result from them, and the
//! nodes read at different times: a result can reach a window behind its node's reading and fill it.
//! Two rounds in a row settle that. Every node counts the rows that its part of the graph starts
//! itself, as a window starts its results. If both rounds end with the same counts, no node started
//! one between its two readings, and nothing was left that could. Every unit rests by then, so
//! nothing starts afterwards either.
//!
//! After the change the units rest until every node announced a reading, which it does only once it
//! applied the change: until then another node can still run the relays of the graph that ends. If a
//! record is unfinished by then, the units run on until its outcome is known, as in the first round.
//! No rebuild follows that a result could run into. The same rounds follow a step that failed before
//! its change applied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use nervix_interconnect::PausedDrainStep;
use nervix_models::{ClusterNodeName, NodeRef};

use super::{PausedPart, PausedParts};

/// What one round of a paused domain's drain waits for on every node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PausedRound {
    /// The outcome of every record, while the domain's units run on.
    Release,
    /// The end of every result that the domain's units started, while they rest.
    Rest,
    /// A reading, which shows that the node applied the change. The units rest, because until every
    /// node did another one can still run the relays of the graph that ends.
    AfterChange,
}

/// What a round of a paused domain's drain ended with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PausedRoundEnd {
    /// The outcome of every record is known.
    Released,
    /// No unit has anything in hand to make a result from, and the outcome of every record is known,
    /// where the graph on each node had started this many rows itself.
    Still {
        new_rows: BTreeMap<ClusterNodeName, u64>,
    },
    /// A record is unfinished that can need what a resting unit left, so the units have to run on.
    Unfinished,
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
        let PausedPart::Read(status) = part else {
            return false;
        };
        match self {
            Self::Release => status.is_drained(),
            Self::Rest => status.is_still(),
            Self::AfterChange => true,
        }
    }

    /// What the newest readings of all nodes say together, or nothing while the round goes on.
    pub(super) fn end(self, parts: &PausedParts) -> Option<PausedRoundEnd> {
        let mut is_over = true;
        let mut is_drained = true;
        let mut new_rows = BTreeMap::new();
        for (node, part) in parts {
            is_over &= self.is_done_by(part);
            let PausedPart::Read(status) = part else {
                continue;
            };
            if self == Self::Rest && status.holds_waiting_record() {
                return Some(PausedRoundEnd::Unfinished);
            }
            is_drained &= status.is_drained();
            if let Some(rest) = &status.rest {
                new_rows.insert(node.clone(), rest.new_rows);
            }
        }
        if !is_over {
            return None;
        }
        if !is_drained {
            return Some(PausedRoundEnd::Unfinished);
        }
        match self {
            Self::Release | Self::AfterChange => Some(PausedRoundEnd::Released),
            Self::Rest => Some(PausedRoundEnd::Still { new_rows }),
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
    /// How many rows the graph on each node had started when the previous round of rest ended.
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
    pub(super) fn after(&mut self, ended: PausedRoundEnd) -> Option<PausedRound> {
        match ended {
            PausedRoundEnd::Released => self.ends_at_rest.then_some(PausedRound::Rest),
            PausedRoundEnd::Unfinished => {
                self.earlier = None;
                Some(PausedRound::Release)
            }
            PausedRoundEnd::Still { new_rows } => {
                if self.ends_such_a_processor || self.earlier.as_ref() == Some(&new_rows) {
                    return None;
                }
                self.earlier = Some(new_rows);
                Some(PausedRound::Rest)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_interconnect::{DomainDrainStatusEnvelope, DomainRestEnvelope};
    use nervix_models::ModelKind;

    use super::{super::super::test_fixtures::named, *};

    /// What a node announces while its units rest.
    #[derive(Clone, Copy, Default)]
    struct Reading {
        /// What the windows and guests have in hand.
        unit_work: u64,
        /// The records in motion, whose outcome is open.
        moving: u64,
        /// The records that wait for another one, whose outcome is open.
        waiting: u64,
        /// The waits of records whose outcome is known already.
        waiting_on: u64,
        /// The messages that emitters hold.
        emitting: u64,
        /// The rows that the graph on the node ever started itself.
        new_rows: u64,
    }

    impl Reading {
        /// A node with nothing left, whose graph had started `new_rows` rows itself.
        fn still(new_rows: u64) -> Self {
            Self {
                new_rows,
                ..Self::default()
            }
        }

        fn announced(self) -> PausedPart {
            PausedPart::Read(DomainDrainStatusEnvelope {
                active_ingestors: 0,
                active_generators: 0,
                outstanding_acks: self.moving + self.waiting,
                buffered_emitter_messages: self.emitting,
                emitter_publishing: Vec::new(),
                rest: Some(DomainRestEnvelope {
                    unit_work: self.unit_work,
                    waiting_record: self.waiting + self.waiting_on != 0,
                    new_rows: self.new_rows,
                }),
            })
        }
    }

    fn parts(first: Reading, second: PausedPart) -> PausedParts {
        PausedParts::from([
            (named("node-1"), first.announced()),
            (named("node-2"), second),
        ])
    }

    fn still(first: u64, second: u64) -> PausedRoundEnd {
        PausedRoundEnd::Still {
            new_rows: BTreeMap::from([(named("node-1"), first), (named("node-2"), second)]),
        }
    }

    fn processor(kind: ModelKind, name: &str) -> NodeRef {
        NodeRef::new(kind, named::<nervix_models::ModelName>(name))
    }

    /// A round of rest goes on while a window has something in hand, a record is in motion or an
    /// emitter holds a message, on any node, and until every node announced a reading. Afterwards it
    /// says how many rows each node had started.
    #[test]
    fn a_round_of_rest_ends_once_nothing_is_left_on_any_node() {
        let round = PausedRound::Rest;
        let busy = [
            Reading {
                unit_work: 1,
                ..Reading::still(8)
            },
            Reading {
                moving: 1,
                ..Reading::still(8)
            },
            Reading {
                emitting: 1,
                ..Reading::still(8)
            },
        ];
        for part in busy.map(Reading::announced) {
            assert_eq!(round.end(&parts(Reading::still(5), part)), None);
        }
        for part in [PausedPart::Awaited, PausedPart::Unanswered] {
            assert_eq!(round.end(&parts(Reading::still(5), part)), None);
        }
        assert_eq!(
            round.end(&parts(Reading::still(5), Reading::still(8).announced())),
            Some(still(5, 8))
        );
    }

    /// A record can wait for the very result that a resting window left, and everything else can wait
    /// behind that record: batches that queue at a consumer it blocks, or a node that has yet to
    /// answer. So the round ends at once, whatever it still waits for elsewhere.
    #[test]
    fn a_record_that_waits_for_another_one_ends_a_round_of_rest_whatever_else_moves() {
        let waiting = Reading {
            waiting: 1,
            ..Reading::still(5)
        };
        let busy = Reading {
            unit_work: 2,
            moving: 3,
            emitting: 1,
            ..Reading::still(8)
        };
        for other in [
            Reading::still(8).announced(),
            busy.announced(),
            PausedPart::Awaited,
            PausedPart::Unanswered,
        ] {
            assert_eq!(
                PausedRound::Rest.end(&parts(waiting, other)),
                Some(PausedRoundEnd::Unfinished)
            );
        }
        let waiting_among_others = Reading { waiting: 1, ..busy };
        assert_eq!(
            PausedRound::Rest.end(&parts(Reading::still(5), waiting_among_others.announced())),
            Some(PausedRoundEnd::Unfinished)
        );
    }

    /// A wait on `REQUIRED WAIT` goes on when another share failed the record. Its source has the answer
    /// then, so nobody waits for what the wait is for, and the units can rest.
    #[test]
    fn a_wait_that_outlasts_the_outcome_of_its_record_holds_no_round_up() {
        let waiting_on = Reading {
            waiting_on: 1,
            ..Reading::still(5)
        };
        for (round, end) in [
            (PausedRound::Release, PausedRoundEnd::Released),
            (PausedRound::Rest, still(5, 8)),
            (PausedRound::AfterChange, PausedRoundEnd::Released),
        ] {
            assert_eq!(
                round.end(&parts(waiting_on, Reading::still(8).announced())),
                Some(end),
                "{round:?}"
            );
        }
    }

    /// While the units run on, one of them can still bring what a record waits for, so the first
    /// round waits for that record too. It waits for nothing that has no record behind it: a window
    /// can always have something in hand then.
    #[test]
    fn the_first_round_ends_with_the_outcome_of_every_record() {
        let round = PausedRound::Release;
        for open in [
            Reading {
                moving: 1,
                ..Reading::still(8)
            },
            Reading {
                waiting: 1,
                ..Reading::still(8)
            },
            Reading {
                emitting: 1,
                ..Reading::still(8)
            },
        ] {
            assert_eq!(round.end(&parts(Reading::still(5), open.announced())), None);
        }
        let busy_window = Reading {
            unit_work: 3,
            ..Reading::still(8)
        };
        assert_eq!(
            round.end(&parts(Reading::still(5), busy_window.announced())),
            Some(PausedRoundEnd::Released)
        );
    }

    /// Once every node announced a reading, every node applied the change, and no unit has to rest any
    /// longer. A record that is unfinished by then may need them, whether it waits for another one or
    /// moves: a flush that some other record blocks can hold it up.
    #[test]
    fn a_round_after_the_change_ends_once_every_node_applied_it() {
        let round = PausedRound::AfterChange;
        for part in [PausedPart::Awaited, PausedPart::Unanswered] {
            assert_eq!(round.end(&parts(Reading::still(5), part)), None);
        }
        for unfinished in [
            Reading {
                moving: 1,
                ..Reading::still(8)
            },
            Reading {
                waiting: 1,
                ..Reading::still(8)
            },
        ] {
            assert_eq!(
                round.end(&parts(Reading::still(5), unfinished.announced())),
                Some(PausedRoundEnd::Unfinished)
            );
        }
        let busy_window = Reading {
            unit_work: 3,
            ..Reading::still(8)
        };
        assert_eq!(
            round.end(&parts(Reading::still(5), busy_window.announced())),
            Some(PausedRoundEnd::Released)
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
    fn a_drain_after_the_change_lets_the_units_run_on_for_unfinished_records() {
        let mut rounds = PausedDrainRounds::after_change();
        assert_eq!(
            rounds.after(PausedRoundEnd::Unfinished),
            Some(PausedRound::Release)
        );
        assert_eq!(rounds.after(PausedRoundEnd::Released), None);
    }

    /// The units rest until two rounds in a row counted the same rows on every node.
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

    /// Unfinished records let the units run on again, and what an earlier round of rest counted says
    /// nothing after that.
    #[test]
    fn unfinished_records_let_the_units_run_on_again() {
        let guest = processor(ModelKind::WasmProcessor, "scored");
        let mut rounds = PausedDrainRounds::before_change([&guest], &[]);
        assert_eq!(
            rounds.after(PausedRoundEnd::Released),
            Some(PausedRound::Rest)
        );
        assert_eq!(rounds.after(still(5, 8)), Some(PausedRound::Rest));
        assert_eq!(
            rounds.after(PausedRoundEnd::Unfinished),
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
