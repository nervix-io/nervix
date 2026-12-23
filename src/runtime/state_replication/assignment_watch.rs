//! Layer: data plane.
//! Owns: which of a unit's state assignments a replica task read last, and the wait for the one the
//! next schedule this node installs publishes.
//! May depend on: the unit's published state assignment and this node's announcements of the
//! assignments it publishes.
//! Must not know: what an assignment says, catch-up rounds, owners, checkpoints, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a replica task looks at its unit's assignment before every catch-up round"
    )
)]

use nervix_primitives::sync::{StdArc, watch};

use super::super::state_assignment::{ScheduledStateAssignment, SharedStateAssignment};

/// Tells the replica task of a unit that this node installed another schedule since the task last
/// looked.
///
/// Every schedule a node installs publishes a new assignment for each of its units, whatever it
/// says of them. The task looks before a round, and whatever the round's steps read of the unit's
/// assignment is the one seen here or a later one. So a task that then waits for another schedule
/// misses none that was installed while the round ran.
#[derive(Debug)]
pub(super) struct AssignmentWatch {
    assignment: SharedStateAssignment,
    /// Announces every assignment this node publishes, whichever unit it belongs to.
    publications: watch::Receiver<u64>,
    /// The assignment the task saw when it last looked. It is held here, so no later assignment
    /// can take its address.
    seen: Option<StdArc<ScheduledStateAssignment>>,
}

impl AssignmentWatch {
    /// Watch `assignment`, whose every change `publications` announces.
    pub(super) fn new(
        assignment: SharedStateAssignment,
        publications: watch::Receiver<u64>,
    ) -> Self {
        Self {
            assignment,
            publications,
            seen: None,
        }
    }

    /// See the assignment published for the unit now.
    pub(super) fn look(&mut self) {
        self.seen = self.assignment.load_full();
    }

    /// Wait until another assignment is published for the unit than the one seen last, or return at
    /// once when one already is.
    pub(super) async fn replaced(&mut self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            // The announcements made so far are marked before the assignment is read. A node stores
            // an assignment before it announces it, so one stored after the read still ends the
            // wait.
            self.publications.borrow_and_update();
            if !self.shows_what_was_seen() {
                return;
            }
            if self.publications.changed().await.is_err() {
                // The runtime that publishes the assignments is gone, and installs no other
                // schedule.
                std::future::pending::<()>().await;
            }
        }
    }

    fn shows_what_was_seen(&self) -> bool {
        match (self.assignment.load().as_ref(), self.seen.as_ref()) {
            (Some(published), Some(seen)) => StdArc::ptr_eq(published, seen),
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        }
    }
}

#[cfg(test)]
#[path = "assignment_watch_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "assignment_watch_shuttle_tests.rs"]
mod shuttle_tests;
