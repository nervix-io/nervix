//! Any sequence of resets, claims and input over what a processor unit keeps waiting for a reset.
//!
//! Layer: test harness.
//!
//! - **Owns.** The sequences a property's input bytes stand for, the reference of where each of
//!   their rows is, and the registered property over them.
//! - **Depends on.** The production backlog, the runtime's entity gates and the fixtures of the
//!   focused backlog tests.
//! - **Must not know.** How a reset replaces a guest, or how a claim moves the state of its key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::panic::AssertUnwindSafe;

use super::*;

/// As many batches as the property's relay keeps for its unit.
const RELAY_CAPACITY: usize = 3;

/// How far a reset has come in the unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Preparing,
    Prepared,
    Committed,
}

/// The reset that covers keys of the unit.
#[derive(Debug, Clone, Copy)]
struct RunningReset {
    scope: WasmStateResetScope,
    stage: Stage,
    /// Whether somebody goes on with the reset, behind its closed gate.
    goes_on: bool,
}

/// A key whose state is on its way to the unit.
struct RunningClaim {
    /// The rows that wait in the claim for the key's state.
    rows: VecDeque<ProcessorBranchInput>,
    /// Whether the claim reported its end.
    reported: bool,
}

/// One of the unit's keys.
struct SequenceKey {
    key: BranchKey,
    claim: Option<RunningClaim>,
    /// The number of the key's row that ran last.
    ran: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowEnd {
    Ran,
    Refused,
}

/// A row the unit took from its relay.
struct TakenRow {
    answer: AckCompletion,
    end: Option<RowEnd>,
}

/// One sequence, driven through the backlog the way the unit's loop drives it.
struct Sequence<'a> {
    unit: &'a mut CoveredUnit,
    gate: nervix_models::GateOperation,
    reset: Option<RunningReset>,
    keys: [SequenceKey; 2],
    /// Every row the unit took, at the number the row holds.
    rows: Vec<TakenRow>,
}

impl<'a> Sequence<'a> {
    /// A new sequence in `unit`, whatever the one before it left there.
    async fn start(unit: &'a mut CoveredUnit) -> Self {
        unit.backlog = ResetBacklog::default();
        let mut sequence = Self {
            unit,
            gate: nervix_models::GateOperation::Coordination(CoordinationIdentity::new(
                named("node-1"),
                1,
                1,
            )),
            reset: None,
            keys: ["alpha", "beta"].map(|name| SequenceKey {
                key: tenant(name),
                claim: None,
                ran: -1,
            }),
            rows: Vec::new(),
        };
        sequence.open_gate().await;
        sequence
    }

    async fn run(mut self, steps: &[u8]) {
        for step in steps {
            self.take(*step).await;
            self.turn();
        }
        self.settle().await;
    }

    /// Does what `step` stands for.
    async fn take(&mut self, step: u8) {
        let argument = usize::from(step / 8);
        let key = argument % 2;
        match step % 8 {
            0 if self.unit.backlog.pauses_input() => {}
            // A command that drains the relays, as a checkpoint does, also takes what they hold
            // back.
            0 | 1 => self.take_from_relay(key),
            2 | 3 => {
                let scope = match argument % 3 {
                    0 => EVERY_KEY,
                    covered => only(&self.keys[covered - 1].key),
                };
                self.reset_goes_on(scope).await;
            }
            4 => self.reset_stops(argument % 2 == 1).await,
            5 => self.claim_goes_on(key),
            _ => {
                self.take_due();
            }
        }
    }

    fn cover(&self) -> ResetCover {
        let Some(reset) = self.reset else {
            return ResetCover::default();
        };
        match reset.stage {
            Stage::Preparing => preparing(reset.scope),
            Stage::Prepared => prepared(reset.scope),
            Stage::Committed => committed(reset.scope),
        }
    }

    fn is_covered(&self, key: usize) -> bool {
        let Some(reset) = self.reset else {
            return false;
        };
        reset
            .scope
            .contains(Some(&self.keys[key].key.fingerprint()))
    }

    /// Whether the unit has yet to commit or abort the reset that covers `key`.
    fn is_replaced(&self, key: usize) -> bool {
        let Some(reset) = self.reset else {
            return false;
        };
        self.is_covered(key) && reset.stage != Stage::Committed
    }

    fn key_of(&self, key: Option<&BranchKey>) -> usize {
        self.keys
            .iter()
            .position(|known| Some(&known.key) == key)
            .expect("a sequence has the rows and claims of its own keys only")
    }

    /// Takes one more row of `key` from the relay.
    fn take_from_relay(&mut self, key: usize) {
        let number = i64::try_from(self.rows.len()).expect("a sequence takes a few rows");
        let (row, answer) = self.unit.answered_row(&self.keys[key].key, number);
        self.rows.push(TakenRow { answer, end: None });
        if let Some(row) = self.unit.backlog.line_up(row) {
            self.pass(row);
        }
    }

    /// Takes the oldest work a reset let go of, and returns whether there was any.
    fn take_due(&mut self) -> bool {
        if let Some(report) = self.unit.backlog.next_claim() {
            self.take_report(report);
            return true;
        }
        let Some(row) = self.unit.backlog.next_input() else {
            return false;
        };
        self.pass(row);
        true
    }

    /// Hands `row` past the reset, and then to the claim of its key or to its branch.
    fn pass(&mut self, row: ProcessorBranchInput) {
        let key = self.key_of(row.batch.key.as_ref());
        let number = value_of(&row);
        let Some(row) = self.unit.backlog.pass(self.cover(), row) else {
            assert!(
                self.is_covered(key),
                "row {number} belongs to a key that the reset leaves alone"
            );
            self.note_refusal(number);
            return;
        };
        match &mut self.keys[key].claim {
            Some(claim) => claim.rows.push_back(row),
            None => self.run_row(key, row),
        }
    }

    fn run_row(&mut self, key: usize, row: ProcessorBranchInput) {
        let number = value_of(&row);
        assert!(
            !self.is_covered(key),
            "row {number} runs although the reset covers its key"
        );
        assert!(
            number > self.keys[key].ran,
            "row {number} runs after row {} of its key",
            self.keys[key].ran
        );
        self.keys[key].ran = number;
        self.end_row(number, RowEnd::Ran);
    }

    /// Notes the end of row `number` if the unit refused it.
    fn note_refusal(&mut self, number: i64) {
        let index = usize::try_from(number).expect("a sequence numbers its rows from zero");
        let answer = self.rows[index].answer.wait_for_progress().now_or_never();
        let Some(answer) = answer else {
            return;
        };
        assert_eq!(
            answer,
            AckProgress::Complete(AckOutcome::NoAck(RESET_STOPPED.to_string()))
        );
        let reset = self.reset.expect("only a reset refuses rows");
        assert!(
            !reset.goes_on,
            "row {number} is refused although the reset goes on"
        );
        self.end_row(number, RowEnd::Refused);
    }

    fn end_row(&mut self, number: i64, end: RowEnd) {
        let index = usize::try_from(number).expect("a sequence numbers its rows from zero");
        let row = &mut self.rows[index];
        assert_eq!(row.end, None, "row {number} ends once");
        row.end = Some(end);
    }

    /// The state of `key` leaves another unit, or arrives here.
    fn claim_goes_on(&mut self, key: usize) {
        let claimed = &mut self.keys[key];
        let Some(claim) = &mut claimed.claim else {
            claimed.claim = Some(RunningClaim {
                rows: VecDeque::new(),
                reported: false,
            });
            return;
        };
        if claim.reported {
            return;
        }
        claim.reported = true;
        let report = recorded(&claimed.key);
        self.take_report(report);
    }

    fn take_report(&mut self, report: ClaimProgress) {
        let cover = self.cover();
        let key = self.key_of(report.key());
        let holds = cover.holds_claim(&report);
        assert_eq!(
            holds,
            self.is_replaced(key),
            "a claim's report waits exactly while the reset replaces the state of its key"
        );
        if holds {
            self.unit.backlog.keep_claim(report);
            return;
        }
        let claim = self.keys[key]
            .claim
            .take()
            .expect("a claim ends with its one report");
        let released = claim.rows.iter().map(value_of).collect::<Vec<_>>();
        let passed = self.unit.backlog.pass_released(cover, claim.rows);
        if self.is_covered(key) {
            assert!(passed.is_empty(), "the reset covers the claimed key");
            for number in released {
                self.note_refusal(number);
            }
            return;
        }
        assert_eq!(
            passed.len(),
            released.len(),
            "no reset covers the claimed key"
        );
        for row in passed {
            self.run_row(key, row);
        }
    }

    /// The reset takes its next step in the unit. A new one of `scope` begins if there is none, and
    /// one that stopped is asked for again.
    async fn reset_goes_on(&mut self, scope: WasmStateResetScope) {
        let reset = match self.reset {
            None => RunningReset {
                scope,
                stage: Stage::Preparing,
                goes_on: false,
            },
            Some(reset) => reset,
        };
        if !reset.goes_on {
            self.gate = self.unit.close_for(reset.scope).await;
            self.unit.backlog.reset_arrived();
            self.reset = Some(RunningReset {
                goes_on: true,
                ..reset
            });
            return;
        }
        let stage = match reset.stage {
            Stage::Preparing => Stage::Prepared,
            Stage::Prepared => Stage::Committed,
            Stage::Committed => {
                self.reset = None;
                self.open_gate().await;
                return;
            }
        };
        self.reset = Some(RunningReset { stage, ..reset });
    }

    /// Nobody goes on with the reset, so its gate opens. The unit lets go of one it has not
    /// committed if the reset also `aborts`.
    async fn reset_stops(&mut self, aborts: bool) {
        let Some(reset) = &mut self.reset else {
            return;
        };
        reset.goes_on = false;
        if aborts && reset.stage != Stage::Committed {
            self.reset = None;
        }
        self.open_gate().await;
    }

    async fn open_gate(&mut self) {
        self.unit
            .runtime
            .release_entity_gate_operation(&self.gate, &self.unit.domain)
            .await
            .expect("the reset releases its gate");
    }

    /// Follows the reset as each turn of the unit's loop does, and looks for its gate when the unit
    /// has to.
    fn turn(&mut self) {
        let cover = self.cover();
        self.unit.backlog.follow(cover);
        let Some(reset) = self.reset else {
            assert_eq!(
                self.unit.backlog.pauses_input(),
                self.unit.backlog.input_is_due(),
                "without a reset, only what one let go of keeps the relays waiting"
            );
            return;
        };
        let opened = self
            .unit
            .backlog
            .until_gate_opens()
            .now_or_never()
            .is_some();
        if !opened || !self.unit.backlog.watches_gate(cover) {
            return;
        }
        let mut stranded = self.unit.look_for_gate(reset.scope);
        if reset.goes_on {
            assert!(stranded.is_empty(), "the reset goes on, so its input waits");
            return;
        }
        for key in 0..self.keys.len() {
            if self.is_covered(key)
                && let Some(claim) = &mut self.keys[key].claim
            {
                stranded.append(&mut claim.rows);
            }
        }
        for row in stranded {
            let number = value_of(&row);
            refuse_stopped(row);
            self.note_refusal(number);
        }
    }

    /// Lets the reset and every claim end, and takes everything that is due by then.
    async fn settle(mut self) {
        while self.reset.is_some() {
            self.reset_goes_on(EVERY_KEY).await;
            self.turn();
        }
        for key in 0..self.keys.len() {
            if self.keys[key].claim.is_some() {
                self.claim_goes_on(key);
            }
        }
        while self.take_due() {}
        for (number, row) in self.rows.iter().enumerate() {
            assert!(
                row.end.is_some(),
                "the unit neither ran nor refused row {number}"
            );
        }
        assert!(!self.unit.backlog.pauses_input());
    }
}

/// However resets, aborts, stopped resets, claims and input follow each other, each row the unit
/// took ends once. The rows of a key run in the order the unit took them and never while a reset
/// covers the key, a row is refused only while nobody goes on with the reset, no row of a key the
/// reset leaves alone waits for it, and a claim's report waits exactly while the reset replaces the
/// state of its key.
#[test]
fn bolero_every_row_a_reset_meets_ends_once_and_in_order() {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the property runtime opens");
    let unit = runtime.block_on(async { CoveredUnit::reading(RELAY_CAPACITY) });
    // Each case starts its own sequence, so what a failed one left in the unit is not read again.
    let mut unit = AssertUnwindSafe(unit);
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(|steps: &[u8]| {
            runtime.block_on(async {
                Sequence::start(&mut unit).await.run(steps).await;
            });
        });
}
