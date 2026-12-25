//! The memory-ordering claims of a reading at rest, explored by Loom over the production counts.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants that let a coordinator tell from readings at rest that no result is
//!   left: a unit that starts one behind a still reading knows that it rests, in a turn of its own as
//!   in a flush, a result that came and went between two still readings shows in the second one's
//!   count, no still reading counts a result that is on its way, and a reading that finds a turn over
//!   finds the record the turn left waiting.
//! - **Depends on.** The production reading, a unit's quiesce counters, the acknowledgement roots of
//!   the rows a graph starts itself, and the Loom runner of `nervix-model-harness`.
//! - **Must not know.** What a unit makes its results from, or how a coordinator compares readings.
//!
//! One thread takes a turn of the unit and the main thread reads, so the only synchronization between
//! them is the counts' own. A unit's course is published through a real channel, which Loom does not
//! see, so a flag that orders nothing by itself stands for it. `just test-loom` runs the models, and
//! `just test-loom-qualification` shows that weakening what each depends on makes it fail.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::{
    InvariantId,
    loom::{explore, spawn},
};
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use super::{
    BranchQuiesceGauges, DomainAtRest, DomainDrainStatus, DomainRestStatus, NodeQuiesceCounters,
    NodeQuiesceWorkGuard, UnitAtRest,
};
use crate::{
    runtime::entity_gate::BranchQuiesceDepths,
    runtime_ack::{AckRequiredWait, AckRootTracker, AckSet},
};

const TURN_BEHIND_READING: InvariantId =
    InvariantId::new("runtime.domain-rest.turn-behind-reading");
const FLUSH_BEHIND_READING: InvariantId =
    InvariantId::new("runtime.domain-rest.flush-behind-reading");
const ROW_BETWEEN_READINGS: InvariantId =
    InvariantId::new("runtime.domain-rest.row-between-readings");
const ROW_ON_ITS_WAY: InvariantId = InvariantId::new("runtime.domain-rest.row-on-its-way");
const RECORD_LEFT_PARKED: InvariantId = InvariantId::new("runtime.domain-rest.record-left-parked");
const RECORD_LEFT_WAITING: InvariantId =
    InvariantId::new("runtime.domain-rest.record-left-waiting");

const TURN_JOINS: &str = "the unit's side only takes one turn and starts at most one row in it";

/// One unit that starts results as time passes, and the acknowledgement roots of its domain.
struct RestingUnit {
    counters: Arc<NodeQuiesceCounters>,
    roots: Arc<AckRootTracker>,
    /// Whether the unit was told to rest.
    rests: AtomicBool,
}

impl RestingUnit {
    fn running() -> Arc<Self> {
        Arc::new(Self {
            counters: Arc::new(NodeQuiesceCounters::default()),
            roots: Arc::new(AckRootTracker::default()),
            rests: AtomicBool::new(false),
        })
    }

    fn begin_rest(&self) {
        self.rests.store(true, Ordering::Relaxed);
    }

    /// Starts a result that is due, unless the unit rests.
    fn start_due_row(&self) -> Option<AckSet> {
        if self.rests.load(Ordering::Relaxed) {
            return None;
        }
        Some(AckSet::new_row(&self.roots))
    }

    /// Reads the unit and its domain's roots as the node does, where nothing else holds work.
    fn read(&self) -> Reading {
        let domain = DomainAtRest {
            units: vec![UnitAtRest {
                counters: Arc::clone(&self.counters),
                starts_results_in_time: true,
            }],
            roots: Some(Arc::clone(&self.roots)),
        };
        let status = domain.read(|| DomainDrainStatus {
            active_ingestors: 0,
            active_generators: 0,
            outstanding_acks: self.roots.outstanding(),
            buffered_emitter_messages: 0,
            emitter_publishing: Vec::new(),
            rest: None,
        });
        Reading {
            rest: status
                .rest
                .assured("a reading at rest says what the unit has in hand"),
            open_records: status.outstanding_acks,
        }
    }
}

/// What the models look at of one reading.
struct Reading {
    rest: DomainRestStatus,
    /// How many records had an open outcome.
    open_records: usize,
}

impl Reading {
    /// Whether the unit had nothing in hand and the outcome of every record was known.
    fn is_still(&self) -> bool {
        self.rest.unit_work == 0 && self.open_records == 0
    }

    /// Whether the unit still had its turn in hand, or the record that the turn left waiting shows.
    fn knows_of_the_record(&self) -> bool {
        self.rest.unit_work != 0 || self.rest.waiting_record
    }
}

/// A unit counts a turn as its work before it looks up its course, and lets go of that work once the
/// row it started has a root.
#[test]
fn loom_a_turn_behind_a_still_reading_starts_no_row_in_time() {
    explore(TURN_BEHIND_READING, || {
        let unit = RestingUnit::running();
        let taking = Arc::clone(&unit);
        let turn = spawn(move || {
            let work = NodeQuiesceWorkGuard::begin(taking.counters.clone());
            let row = taking.start_due_row();
            drop(work);
            row
        });
        unit.begin_rest();
        let reading = unit.read();
        let row = turn.join().assured(TURN_JOINS);
        assert!(
            !reading.is_still() || row.is_none(),
            "a turn started a result behind a reading that found its unit still"
        );
        drop(row);
    });
}

/// A drain can ask for a flush right after a reading. The unit owes it from then on, and looks up its
/// course as it begins the flush.
#[test]
fn loom_a_flush_behind_a_still_reading_starts_no_row_in_time() {
    explore(FLUSH_BEHIND_READING, || {
        let unit = RestingUnit::running();
        let taking = Arc::clone(&unit);
        let flush = spawn(move || {
            taking.counters.begin_force_flush_obligation();
            let row = taking.start_due_row();
            taking.counters.complete_force_flush_obligation();
            row
        });
        unit.begin_rest();
        let reading = unit.read();
        let row = flush.join().assured(TURN_JOINS);
        assert!(
            !reading.is_still() || row.is_none(),
            "a flush started a result behind a reading that found its unit still"
        );
        drop(row);
    });
}

/// Input that arrives from another node can fill a window after its own node was read, and the
/// result's outcome can be known before the node is read again. The turn that the model looks at is
/// one the first reading came before and the second did not.
#[test]
fn loom_a_row_that_came_and_went_between_two_still_readings_shows_in_the_count() {
    explore(ROW_BETWEEN_READINGS, || {
        let unit = RestingUnit::running();
        let was_read = Arc::new(AtomicBool::new(false));
        let taking = Arc::clone(&unit);
        let input_arrives = Arc::clone(&was_read);
        let turn = spawn(move || {
            if !input_arrives.load(Ordering::Relaxed) {
                return false;
            }
            let work = NodeQuiesceWorkGuard::begin(taking.counters.clone());
            let row = taking.start_due_row();
            let has_started = row.is_some();
            if let Some(row) = row {
                row.ack_success();
            }
            drop(work);
            has_started
        });
        let earlier = unit.read();
        was_read.store(true, Ordering::Relaxed);
        // The flag stands for the second round here: a turn that finds it raised can lie behind the
        // second reading, and nothing is claimed of that one.
        unit.begin_rest();
        let later = unit.read();
        let has_started = turn.join().assured(TURN_JOINS);
        assert!(earlier.is_still(), "nothing began before the first reading");
        assert!(
            !has_started || !later.is_still() || later.rest.new_rows > earlier.rest.new_rows,
            "a result came and went between two still readings that count the same rows"
        );
    });
}

/// A row counts once its root has begun, and the reading takes the count before the roots. So a
/// reading that counts the row and finds no root of it has seen its outcome.
#[test]
fn loom_a_still_reading_counts_no_row_that_is_on_its_way() {
    explore(ROW_ON_ITS_WAY, || {
        let unit = RestingUnit::running();
        let taking = Arc::clone(&unit);
        let turn = spawn(move || taking.start_due_row());
        let reading = unit.read();
        let row = turn.join().assured(TURN_JOINS);
        assert!(
            !reading.is_still() || reading.rest.new_rows == 0,
            "a still reading counted a result whose outcome is open"
        );
        drop(row);
    });
}

/// A record that waits on `REQUIRED WAIT` parks its share within the turn that took it in.
#[test]
fn loom_a_reading_that_finds_a_turn_over_finds_the_share_it_parked() {
    explore(RECORD_LEFT_PARKED, || {
        let unit = RestingUnit::running();
        let work = NodeQuiesceWorkGuard::begin(unit.counters.clone());
        let (record, _source) = AckSet::tracked_root(Arc::clone(&unit.roots));
        let turn = spawn(move || {
            let wait = AckRequiredWait::new([&record]);
            drop(work);
            (record, wait)
        });
        let reading = unit.read();
        let left = turn.join().assured(TURN_JOINS);
        assert!(
            reading.knows_of_the_record(),
            "a reading found a turn over without the share it parked"
        );
        drop(left);
    });
}

/// A correlator and a guest keep a record with an active share, so its branch publishes that the
/// record waits, before the turn that took it in lets go of its work.
#[test]
fn loom_a_reading_that_finds_a_turn_over_finds_the_record_its_branch_keeps() {
    explore(RECORD_LEFT_WAITING, || {
        let unit = RestingUnit::running();
        let work = NodeQuiesceWorkGuard::begin(unit.counters.clone());
        let mut branch = BranchQuiesceGauges::new(unit.counters.clone());
        let turn = spawn(move || {
            branch.publish(BranchQuiesceDepths {
                waiting_record: true,
                ..BranchQuiesceDepths::default()
            });
            drop(work);
            branch
        });
        let reading = unit.read();
        let branch = turn.join().assured(TURN_JOINS);
        assert!(
            reading.knows_of_the_record(),
            "a reading found a turn over without the record its branch keeps"
        );
        drop(branch);
    });
}
