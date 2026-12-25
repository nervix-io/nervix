//! A materialized relay unit that takes rows over while a planned move drains, freezes and copies
//! it, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** One invariant of a materialized claimant. Whenever a planned move captures the unit,
//!   the captured rows have the row of every forget the unit asked for, and stay the unit's newest
//!   while the move holds it. So a moved row is among the captured ones or still in its holder, and
//!   once the move has committed or was given up, the unit takes over every row it lacks.
//! - **Depends on.** The two relay units of the state task tests that move rows between them, the
//!   production state task, partition moves and published holdings, the freeze of a planned move,
//!   and the server Shuttle runner.
//! - **Must not know.** How captured rows are sealed or travel, or how a move is coordinated: one
//!   node stands for both owners of the unit, which run it one after the other.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_spinning_interleavings;

use super::*;
use crate::runtime::{
    materialized_snapshot::MaterializedGeneration,
    test_fixtures::{FreezingMove, picked},
};

/// How a planned move ends once it has captured the unit.
#[derive(Clone, Copy)]
enum MoveEnding {
    /// Its commit is refused, and the unit goes on where it runs.
    GivenUp,
    /// The unit's next owner runs it from the captured rows.
    Committed,
}

impl MovingRows {
    /// Begins a planned move of the second unit once that unit has no work left, as the move's drain
    /// does.
    async fn freeze_current(&self) -> FreezingMove {
        let relay = NodeRef::new(ModelKind::Relay, named::<RelayName>("profiles"));
        let moved = DomainNodeUnitRef::new(relay.in_domain(&self.domain), Self::CURRENT);
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(planned_move) = FreezingMove::begin(&self.runtime, &moved) {
                return planned_move;
            }
            yield_now().await;
        }
    }

    /// Runs the second unit from the rows a planned move captured, as its next owner does.
    async fn start_next_owner(&self, captured: &MaterializedGeneration) -> RunningUnit {
        // The next owner is another node, which has nothing else of the unit.
        self.runtime
            .inner
            .replicated_materialized_stream_states
            .retain(|placement, _| placement.unit != Self::CURRENT);
        let mut held = Vec::new();
        for record in captured.records() {
            held.push((record.branch.clone(), record.row.clone()));
        }
        Self::run(
            &self.runtime,
            &self.domain,
            &self.revision,
            Self::CURRENT,
            held,
        )
        .await
    }
}

/// A planned move drains, freezes and captures the unit at any moment relative to the claims and
/// installs of the rows that move to it. The unit counts an install as its work or leaves the row
/// with its holder. Then the move commits or is given up, and the unit that runs from then on takes
/// over whatever is left.
fn a_claim_racing_the_capture_of_a_planned_move() {
    shuttle::future::block_on(async {
        let rows = MovingRows::start().await;
        let owner = rows.start_current().await;
        let_the_raced_work_go_on().await;
        let planned_move = rows.freeze_current().await;
        let_the_raced_work_go_on().await;
        let captured = owner.read.capture();
        let_the_raced_work_go_on().await;

        for tenant in MovingRows::MOVED {
            let key = string_branch_key("tenant", tenant);
            let is_captured = captured.records().iter().any(|record| record.branch == key);
            assert!(
                is_captured || rows.former.holds(tenant),
                "the unit had a row forgotten that its next owner would start without"
            );
        }
        assert_eq!(
            captured.revision(),
            owner.read.current_lsm(),
            "a unit changed its rows after a planned move captured them"
        );

        let owner = match picked(&[MoveEnding::GivenUp, MoveEnding::Committed]) {
            MoveEnding::GivenUp => {
                planned_move.give_up();
                owner
            }
            MoveEnding::Committed => {
                // A node ends its hold on a moved unit only once it runs the committed placement:
                // the former owner has ended the unit by then, and the next one has started it.
                rows.stop(MovingRows::CURRENT).await;
                let next_owner = rows.start_next_owner(&captured).await;
                planned_move.complete();
                next_owner
            }
        };
        // A row that nobody claims any more leaves this waiting, which Shuttle reports as a
        // deadlock.
        rows.until_every_row_moved().await;
        for tenant in MovingRows::MOVED {
            assert!(owner.holds(tenant), "the move lost a row");
            assert!(!rows.former.holds(tenant));
        }
        rows.stop(MovingRows::CURRENT).await;
        rows.stop(MovingRows::FORMER).await;
        // The tasks that the units started end before the model does. Shuttle would drop one in the
        // middle of a step, where it cannot wait for a lock that another task holds.
        MovingRows::settle().await;
    });
}

#[test]
fn shuttle_a_planned_move_captures_every_row_whose_forget_its_materialized_claimant_asks_for() {
    // An install that nothing counts as the unit's work shows in about one of a hundred PCT
    // schedules, so the check explores a thousand. The move can spin until the unit goes on, which a
    // depth-first search never leaves.
    check_spinning_interleavings(a_claim_racing_the_capture_of_a_planned_move);
}
