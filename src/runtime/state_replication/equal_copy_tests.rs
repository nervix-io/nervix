//! That the copies replicas save of a materialized relay's rows say only what the owner said, and
//! nothing of the server that saved them.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** That two replicas which took one revision save the same bytes, however often each of
//!   them was assigned to the relay, and that a replica which restarts from its own save goes on
//!   taking its owner's copies.
//! - **Depends on.** The servers of the replica-save tests, the production checkpoint writer and
//!   the production installation of an owner's copy on a replica.
//! - **Must not know.** How a copy travelled, how a recovery compares the surviving copies, or
//!   placement decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// How often the server that replicated the relay first was assigned to it: when the relay was
/// placed, when a second replica joined, and when that one was replaced.
const ASSIGNMENTS: usize = 3;

impl SavingServer {
    /// The relay's rows on this server, which was assigned as their replica `assignments` times in
    /// one process.
    async fn replicated_rows_assigned(
        &self,
        assignments: usize,
    ) -> MaterializedRelayStateAssignment {
        for _ in 1..assignments {
            self.replicated_rows(EARLIER_RUN).await;
        }
        self.replicated_rows(EARLIER_RUN).await
    }

    /// The relay's one row at revision `lsm`, as its owner sent it.
    fn sent_row(&self, lsm: u64) -> RestoredMaterializedSnapshot {
        let row = row(lsm);
        let mut copy = RestoredMaterializedSnapshot::from_captured_generation(
            self.runtime.executor(),
            MaterializedGeneration::new(
                lsm,
                1,
                row.arrow_schema(),
                vec![MaterializedGenerationRecord {
                    _identity: None,
                    branch: None,
                    row,
                    standing: Default::default(),
                }],
            ),
        );
        copy.lineage = CheckpointLineage::new(EARLIER_RUN);
        copy
    }

    /// Takes the owner's copy at revision `lsm`.
    fn take_row(
        &self,
        state: &MaterializedRelayStateAssignment,
        lsm: u64,
    ) -> error_stack::Result<(), RuntimeStateOperationError> {
        state
            .installer
            .as_ref()
            .assured("the replica installs the owner's copies")
            .install(self.sent_row(lsm))
    }

    /// The copy of the relay's rows this server's store selects.
    fn stored_rows(&self) -> CheckpointMetadata {
        self.store()
            .selected_copy(&rows(EARLIER_RUN))
            .assured("the store reads back")
            .assured("the replica saved the rows")
            .metadata
    }
}

/// A recovery compares the surviving copies of a lost owner by their bytes, and trusts none of them
/// when two copies of one revision differ. So a server's own save must not tell how often that
/// server was assigned to the relay: two replicas that joined at different times would each hold
/// every row, and the recovery would begin without any.
#[nervix_primitives::test]
async fn replicas_that_joined_at_different_times_save_equal_copies() {
    let first = SavingServer::new();
    let first_rows = first.replicated_rows_assigned(ASSIGNMENTS).await;
    let joined = SavingServer::new();
    let joined_rows = joined.replicated_rows_assigned(1).await;
    for (server, state) in [(&first, &first_rows), (&joined, &joined_rows)] {
        server
            .take_row(state, 5)
            .assured("a replica takes its owner's first copy");
        assert_eq!(
            server.saved_rows(state).await,
            Some(revision(EARLIER_RUN, 5))
        );
    }

    let first = first.stored_rows();
    let joined = joined.stored_rows();
    assert_eq!(first.revision(), joined.revision());
    assert_eq!(first.length, joined.length);
    assert_eq!(first.digest, joined.digest);
}

/// A replica that restarts begins with its own save. Its owner still runs, and can have been
/// assigned to the relay less often than the replica was before it saved. The replica takes the
/// owner's next copy all the same: refusing it would leave the replica behind for as long as that
/// owner runs.
#[nervix_primitives::test]
async fn a_replica_that_restarts_from_its_own_save_takes_its_owners_next_copy() {
    let server = SavingServer::new();
    let ended = server.replicated_rows_assigned(ASSIGNMENTS).await;
    server
        .take_row(&ended, 5)
        .assured("a replica takes its owner's first copy");
    assert_eq!(
        server.saved_rows(&ended).await,
        Some(revision(EARLIER_RUN, 5))
    );
    // The process ends: only its store is left.
    server
        .runtime
        .inner
        .replicated_materialized_stream_states
        .remove(&rows(EARLIER_RUN));

    let restarted = server.replicated_rows_assigned(1).await;
    assert_eq!(
        restarted.persistence.read().current_revision(),
        revision(EARLIER_RUN, 5)
    );
    server
        .take_row(&restarted, 6)
        .assured("the replica takes the next copy of the same owner run");
    assert_eq!(
        server.saved_rows(&restarted).await,
        Some(revision(EARLIER_RUN, 6))
    );
}
