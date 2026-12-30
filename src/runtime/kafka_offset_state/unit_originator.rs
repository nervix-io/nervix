//! The originator one running ingestor unit commits its domain offsets through.
//!
//! Layer: data plane.
//! - **Owns.** The originator a running unit holds, its replacement by a rebind of the offsets that
//!   keeps the unit running, what becomes of a commit such a rebind overtakes, and the end of a
//!   commit's wait for its replicas once the schedule took the unit from its node, dropped the unit
//!   or its domain, or ended its domain by an enforced stop.
//! - **Depends on.** The offset state's originators and quorum wait, the assignment they are
//!   granted under, and publication and watch primitives.
//! - **Must not know.** Which unit runs where, how a node learns that it lost or dropped one, why
//!   its offsets are rebound, brokers, graph scheduling, Plexus or transfer framing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::DomainOffsetPosition;
use nervix_primitives::{
    publication::ArcSwap,
    sync::{StdArc, watch},
};

use super::{
    KafkaOffsetStateOriginator, RuntimeStatePlacement, StateAuthorityError, StateReplicationError,
};

/// Why a running unit's commits stop waiting for their replicas to confirm a position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum OffsetReplicaWaitEnd {
    /// The schedule took the unit from this node, so its replicas follow another owner or none.
    Superseded,
    /// The ingestor or its domain was dropped, so nobody reads on from its position.
    Dropped,
    /// An enforced stop reached its deadline while this node still owns the unit.
    StopEnforced,
}

impl OffsetReplicaWaitEnd {
    fn into_error(self, placement: RuntimeStatePlacement) -> StateReplicationError {
        match self {
            Self::Superseded => StateReplicationError::Superseded { placement },
            Self::Dropped => StateReplicationError::Dropped { placement },
            Self::StopEnforced => StateReplicationError::StopEnforced { placement },
        }
    }
}

/// The originator one running ingestor unit commits its domain offsets through.
///
/// A reassignment that keeps the unit running on its node, such as one that replaces a replica of
/// its offsets, rebinds the offsets to a new assignment generation and hands the unit the
/// originator that generation issues, both in one critical section of the offsets' assignment. A
/// unit the schedule stopped keeps the originator it last held, which every later binding refuses.
#[derive(Debug)]
pub(in crate::runtime) struct UnitOffsetOriginator {
    /// Where the unit's offsets are kept, under every assignment they are bound to.
    placement: RuntimeStatePlacement,
    /// Replaced only by a rebind of the offsets, for as long as the unit runs.
    originator: ArcSwap<KafkaOffsetStateOriginator>,
    /// Published once the unit stops for a cause whose replica confirmations will never come or are
    /// no longer waited for. It stays published, so a commit the unit makes as it closes finds it
    /// too.
    wait_end: watch::Sender<Option<OffsetReplicaWaitEnd>>,
}

/// A position a running unit committed.
pub(in crate::runtime) struct CommittedUnitOffset {
    /// The originator the commit was recorded under.
    pub(in crate::runtime) originator: StdArc<KafkaOffsetStateOriginator>,
    /// The revision the commit is stamped with.
    pub(in crate::runtime) lsm: u64,
}

impl UnitOffsetOriginator {
    pub(in crate::runtime) fn new(originator: KafkaOffsetStateOriginator) -> Self {
        Self {
            placement: originator.placement().clone(),
            originator: ArcSwap::from_pointee(originator),
            wait_end: watch::Sender::new(None),
        }
    }

    pub(in crate::runtime) fn placement(&self) -> &RuntimeStatePlacement {
        &self.placement
    }

    /// The originator the unit's next operation acts under.
    pub(in crate::runtime) fn current(&self) -> StdArc<KafkaOffsetStateOriginator> {
        self.originator.load_full()
    }

    /// Hands the running unit the originator a rebind of its offsets issues.
    pub(super) fn replace(&self, originator: KafkaOffsetStateOriginator) {
        self.originator.store(StdArc::new(originator));
    }

    /// Ends the wait of every commit of the unit for its replicas, of the one under way and of each
    /// later one, recording `reason` when no earlier reason already ended those waits.
    ///
    /// The unit is told to stop before this. The source takes a commit that ends here for one that
    /// failed, and a source that went on would deliver the record again.
    pub(in crate::runtime) fn end_waits_for_replicas(&self, reason: OffsetReplicaWaitEnd) {
        self.wait_end.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(reason);
            true
        });
    }

    /// Waits until as many replicas as the offsets' assignment requires hold what the unit
    /// `committed`.
    ///
    /// Nothing but [`Self::end_waits_for_replicas`] ends the wait before that, and it leaves the
    /// position unconfirmed unless the replicas already hold it.
    pub(in crate::runtime) async fn wait_for_replicas(
        &self,
        committed: &CommittedUnitOffset,
    ) -> error_stack::Result<(), StateReplicationError> {
        let offsets = committed.originator.read();
        let mut wait_end = self.wait_end.subscribe();
        let reason = nervix_primitives::select! {
            biased;
            () = offsets.wait_for_replica_quorum(committed.lsm) => return Ok(()),
            ended = wait_end.wait_for(Option::is_some) => (*ended
                .assured("the originator keeps its wait-end watch for as long as the wait runs"))
                .assured("wait_for completes only once a wait-end reason is published"),
        };
        // The wait for the replicas can give up its turn before it looks at them. What they hold by
        // now decides the commit all the same.
        if offsets.has_replica_quorum(committed.lsm) {
            return Ok(());
        }
        Err(Report::new(reason.into_error(self.placement.clone())))
    }

    /// Record `position` under the originator the unit holds, or under its successor when a rebind
    /// that keeps the unit overtakes the commit.
    pub(in crate::runtime) fn apply_committed_offset(
        &self,
        position: &DomainOffsetPosition,
    ) -> Result<CommittedUnitOffset, Report<StateAuthorityError>> {
        self.apply_begun_commit(self.current(), position)
    }

    /// Record `position` under `originator`, which the unit held when the commit began, or under
    /// the successor a rebind handed the unit since.
    ///
    /// A commit the rebind refused waits for that rebind's critical section, which hands a kept
    /// unit its successor, so the originator the unit holds afterwards decides the commit: a
    /// successor records it, and a unit that was handed none was stopped or lost its offsets to
    /// another node, which refuses it for good. Each further attempt takes another rebind that
    /// kept the unit, so the attempts end when the rebinds do.
    fn apply_begun_commit(
        &self,
        mut originator: StdArc<KafkaOffsetStateOriginator>,
        position: &DomainOffsetPosition,
    ) -> Result<CommittedUnitOffset, Report<StateAuthorityError>> {
        loop {
            let refusal = match originator.apply_committed_offset(position) {
                Ok(lsm) => return Ok(CommittedUnitOffset { originator, lsm }),
                Err(refusal) => refusal,
            };
            let held = originator
                .read
                .state
                .assignment
                .serialize(|| self.current());
            if held.same_assignment(&originator) {
                return Err(refusal);
            }
            originator = held;
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{pin::pin, time::Duration};

    use futures_util::{FutureExt as _, poll};
    use nervix_models::{ClusterNodeName, DomainName, ModelKind, ModelName};
    use nervix_primitives::sync::Arc;

    use super::{
        super::{ReplicatedKafkaOffsetState, StateReplicationRoles},
        *,
    };
    use crate::runtime::RuntimeState;

    /// Where the tests keep their offsets.
    fn offset_placement() -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("default")
                .assured("the test domain name satisfies the domain grammar"),
            state: RuntimeState::KafkaOffset,
            kind: ModelKind::Ingestor,
            identifier: ModelName::parse("source")
                .assured("the test model name satisfies the model-name grammar"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        }
    }

    /// The node that originates the offsets the tests commit.
    fn originating_node() -> ClusterNodeName {
        ClusterNodeName::parse("node-1").assured("the owner name is valid")
    }

    /// The offsets `originating_node` originates and the node `replica` replicates.
    fn replicated_to(replica: &str) -> StateReplicationRoles {
        let replica = ClusterNodeName::parse(replica).assured("the replica name is valid");
        StateReplicationRoles::new(Some(originating_node()), vec![replica], 0)
    }

    /// The offsets `originating_node` originates, whose commits wait until the node `replica`
    /// confirms them.
    fn confirmed_by(replica: &ClusterNodeName) -> StateReplicationRoles {
        StateReplicationRoles::new(Some(originating_node()), vec![replica.clone()], 1)
    }

    /// The node whose confirmation the commits of the tests wait for.
    fn confirming_node() -> ClusterNodeName {
        ClusterNodeName::parse("node-2").assured("the replica name is valid")
    }

    /// The next offset of the one partition the tests commit.
    fn next_offset(offset: i64) -> DomainOffsetPosition {
        DomainOffsetPosition {
            topic: "events".into(),
            partition: 0,
            offset,
        }
    }

    /// Offsets no unit committed yet, and the unit that runs on them where they are originated.
    fn running_unit() -> (Arc<ReplicatedKafkaOffsetState>, Arc<UnitOffsetOriginator>) {
        running_unit_under(replicated_to("node-2"))
    }

    /// As [`running_unit`], for offsets bound to `roles`.
    fn running_unit_under(
        roles: StateReplicationRoles,
    ) -> (Arc<ReplicatedKafkaOffsetState>, Arc<UnitOffsetOriginator>) {
        let state = Arc::new(
            ReplicatedKafkaOffsetState::new(offset_placement(), None)
                .assured("an empty primary initializes"),
        );
        let originator =
            ReplicatedKafkaOffsetState::bind(&state, roles, Some(&originating_node()), 2)
                .originator
                .assured("the primary may commit offsets");
        (state, Arc::new(UnitOffsetOriginator::new(originator)))
    }

    #[test]
    fn a_kept_unit_commits_after_each_replica_change_that_fences_the_originator_it_held() {
        let (state, unit) = running_unit();
        let started = unit
            .apply_committed_offset(&next_offset(4))
            .assured("the unit commits under the binding it started with");
        assert_eq!(started.lsm, 1);
        // The second change puts the first one back, as the restore of a failed swap does.
        for (offset, replica) in [(5, "node-3"), (6, "node-2")] {
            let superseded = unit.current();
            let bound = ReplicatedKafkaOffsetState::bind_running(
                &state,
                replicated_to(replica),
                Some(&originating_node()),
                2,
                &unit,
            )
            .originator
            .assured("the primary still originates its offsets");
            assert!(
                superseded.apply_committed_offset(&next_offset(99)).is_err(),
                "the replica change superseded the originator the unit held"
            );
            let committed = unit
                .apply_committed_offset(&next_offset(offset))
                .assured("the kept unit commits under the binding the change issued");
            assert!(committed.originator.same_assignment(&bound));
            assert_eq!(
                ReplicatedKafkaOffsetState::read(&state).next_offset("events", 0),
                Some(offset)
            );
        }
    }

    #[test]
    fn a_commit_replica_changes_overtake_is_recorded_under_the_originator_the_last_one_issued() {
        let (state, unit) = running_unit();
        let overtaken = unit.current();
        for replica in ["node-3", "node-2"] {
            ReplicatedKafkaOffsetState::bind_running(
                &state,
                replicated_to(replica),
                Some(&originating_node()),
                2,
                &unit,
            );
        }
        let committed = unit
            .apply_begun_commit(overtaken, &next_offset(5))
            .assured("changes that keep the unit refuse none of its commits");
        let in_force = ReplicatedKafkaOffsetState::current_originator(&state)
            .assured("the primary still originates its offsets");
        assert!(committed.originator.same_assignment(&in_force));
        assert_eq!(committed.lsm, 1);
        assert_eq!(
            ReplicatedKafkaOffsetState::read(&state).next_offset("events", 0),
            Some(5)
        );
    }

    #[test]
    fn a_unit_the_schedule_stopped_is_refused_by_every_later_binding() {
        let (state, stopped) = running_unit();
        stopped
            .apply_committed_offset(&next_offset(4))
            .assured("the unit commits under the binding it started with");
        let successor = ReplicatedKafkaOffsetState::bind(
            &state,
            replicated_to("node-2"),
            Some(&originating_node()),
            2,
        )
        .originator
        .assured("the primary still originates its offsets");
        assert!(stopped.apply_committed_offset(&next_offset(5)).is_err());
        successor
            .apply_committed_offset(&next_offset(6))
            .assured("the unit that replaced it commits");
        assert!(stopped.apply_committed_offset(&next_offset(7)).is_err());
        assert_eq!(
            ReplicatedKafkaOffsetState::read(&state).next_offset("events", 0),
            Some(6)
        );
    }

    #[test]
    fn a_unit_whose_offsets_moved_to_another_node_is_refused() {
        let (state, unit) = running_unit();
        let moved = ReplicatedKafkaOffsetState::bind_running(
            &state,
            StateReplicationRoles::new(
                Some(ClusterNodeName::parse("node-2").assured("the new owner name is valid")),
                vec![originating_node()],
                0,
            ),
            Some(&originating_node()),
            2,
            &unit,
        );
        assert!(moved.originator.is_none());
        assert!(unit.apply_committed_offset(&next_offset(5)).is_err());
        assert_eq!(
            ReplicatedKafkaOffsetState::read(&state).next_offset("events", 0),
            None
        );
    }

    /// The replica follows the node that took the unit over, so it confirms nothing to this one.
    #[nervix_primitives::test]
    async fn a_unit_another_node_took_over_ends_its_waits_unconfirmed() {
        let (_state, unit) = running_unit_under(confirmed_by(&confirming_node()));
        let committed = unit
            .apply_committed_offset(&next_offset(4))
            .assured("the unit commits under the binding it started with");
        let mut waiting = pin!(unit.wait_for_replicas(&committed));
        assert!(
            poll!(waiting.as_mut()).is_pending(),
            "a unit its node keeps waits for its replica"
        );

        unit.end_waits_for_replicas(OffsetReplicaWaitEnd::Superseded);
        let unconfirmed = nervix_primitives::time::timeout(Duration::from_secs(2), waiting)
            .await
            .assured("the wait ends without the replica")
            .err()
            .assured("nobody confirmed the position");
        assert!(matches!(
            unconfirmed.current_context(),
            StateReplicationError::Superseded { .. }
        ));

        // The unit can commit once more as it closes, and nothing marks the unit again then.
        let late = unit
            .apply_committed_offset(&next_offset(5))
            .assured("the node still originates the offsets until the unit ended");
        let ended = unit
            .wait_for_replicas(&late)
            .now_or_never()
            .assured("a later wait ends at once");
        assert!(ended.is_err());
    }

    #[test]
    fn a_position_the_replica_holds_stays_confirmed_after_another_node_took_the_unit_over() {
        let (state, unit) = running_unit_under(confirmed_by(&confirming_node()));
        let committed = unit
            .apply_committed_offset(&next_offset(4))
            .assured("the unit commits under the binding it started with");
        state
            .replication()
            .record(&confirming_node(), committed.lsm);
        unit.end_waits_for_replicas(OffsetReplicaWaitEnd::Superseded);
        let ended = unit
            .wait_for_replicas(&committed)
            .now_or_never()
            .assured("the replica holds the position");
        assert!(ended.is_ok());
    }

    fn matches_reason(error: &StateReplicationError, reason: OffsetReplicaWaitEnd) -> bool {
        match reason {
            OffsetReplicaWaitEnd::Superseded => {
                matches!(error, StateReplicationError::Superseded { .. })
            }
            OffsetReplicaWaitEnd::Dropped => {
                matches!(error, StateReplicationError::Dropped { .. })
            }
            OffsetReplicaWaitEnd::StopEnforced => {
                matches!(error, StateReplicationError::StopEnforced { .. })
            }
        }
    }

    #[nervix_primitives::test]
    async fn a_drop_or_enforced_stop_ends_unconfirmed_waits_with_its_own_reason_and_keeps_confirmed_positions()
     {
        for reason in [
            OffsetReplicaWaitEnd::Dropped,
            OffsetReplicaWaitEnd::StopEnforced,
        ] {
            let (state, unit) = running_unit_under(confirmed_by(&confirming_node()));
            let committed = unit
                .apply_committed_offset(&next_offset(4))
                .assured("the unit commits under the binding it started with");
            let mut waiting = pin!(unit.wait_for_replicas(&committed));
            assert!(
                poll!(waiting.as_mut()).is_pending(),
                "an owned unit waits for its replica before {reason:?}"
            );

            unit.end_waits_for_replicas(reason);
            // A second mark with another reason never overwrites the first cause.
            unit.end_waits_for_replicas(OffsetReplicaWaitEnd::Superseded);
            let unconfirmed = nervix_primitives::time::timeout(Duration::from_secs(2), waiting)
                .await
                .assured("the wait ends without the replica")
                .err()
                .assured("nobody confirmed the position");
            assert!(
                matches_reason(unconfirmed.current_context(), reason),
                "expected {reason:?}, got {:?}",
                unconfirmed.current_context()
            );

            // A later commit during close ends immediately with the same reason unless confirmed.
            let late_unconfirmed = unit
                .apply_committed_offset(&next_offset(5))
                .assured("the node still originates the offsets until the unit ended");
            let late_err = unit
                .wait_for_replicas(&late_unconfirmed)
                .now_or_never()
                .assured("a later wait ends at once")
                .err()
                .assured("nobody confirmed the later position");
            assert!(matches_reason(late_err.current_context(), reason));

            let late_confirmed = unit
                .apply_committed_offset(&next_offset(6))
                .assured("the node still originates the offsets until the unit ended");
            state
                .replication()
                .record(&confirming_node(), late_confirmed.lsm);
            let confirmed = unit
                .wait_for_replicas(&late_confirmed)
                .now_or_never()
                .assured("a position the replica holds finishes at once");
            assert!(confirmed.is_ok());
        }
    }

    #[cfg(feature = "shuttle")]
    mod shuttle_checks {
        use std::collections::BTreeSet;

        use nervix_model_harness::shuttle::check_interleavings;
        use nervix_primitives::thread;

        use super::*;

        const MODEL_THREAD_JOINS: &str =
            "Shuttle fails the whole execution when a model thread panics, so no join observes one";

        const MODEL_TASK_JOINS: &str =
            "Shuttle fails the whole execution when a model task panics, so no join observes one";

        /// A unit that keeps running commits while its offsets are bound to one replica after
        /// another. Each rebind hands the unit its successor before anyone can observe that rebind
        /// completed, so a commit the rebind overtook is recorded under it: no commit is refused,
        /// each is stamped with a revision of its own, and the unit ends with the originator in
        /// force.
        #[test]
        fn shuttle_a_kept_unit_commits_through_every_rebind_of_its_offsets() {
            check_interleavings(|| {
                let (state, unit) = running_unit();
                let rebinding = thread::spawn({
                    let state = state.clone();
                    let unit = unit.clone();
                    move || {
                        for replica in ["node-3", "node-2"] {
                            let bound = ReplicatedKafkaOffsetState::bind_running(
                                &state,
                                replicated_to(replica),
                                Some(&originating_node()),
                                2,
                                &unit,
                            );
                            assert!(bound.originator.is_some());
                        }
                    }
                });
                let mut revisions = Vec::new();
                for offset in [1, 2] {
                    let committed = unit.apply_committed_offset(&next_offset(offset));
                    let Ok(committed) = committed else {
                        panic!("a rebind that kept the unit refused its commit of {offset}");
                    };
                    revisions.push(committed.lsm);
                }
                rebinding.join().assured(MODEL_THREAD_JOINS);
                assert_eq!(revisions, [1, 2]);
                assert_eq!(
                    ReplicatedKafkaOffsetState::read(&state).next_offset("events", 0),
                    Some(2)
                );
                let in_force = ReplicatedKafkaOffsetState::current_originator(&state)
                    .assured("the node still originates its offsets");
                assert!(unit.current().same_assignment(&in_force));
            });
        }

        /// A unit the schedule stopped still commits while its successor is bound. The binding hands
        /// it nothing, so the commit is recorded before the successor commits or refused for good,
        /// and never replaces what the successor committed.
        #[test]
        fn shuttle_a_stopped_unit_never_replaces_what_its_successor_committed() {
            check_interleavings(|| {
                let (state, stopped) = running_unit();
                let late = thread::spawn({
                    let stopped = stopped.clone();
                    move || stopped.apply_committed_offset(&next_offset(5)).is_ok()
                });
                let successor = ReplicatedKafkaOffsetState::bind(
                    &state,
                    replicated_to("node-3"),
                    Some(&originating_node()),
                    2,
                )
                .originator
                .assured("the node still originates its offsets");
                let lsm = successor
                    .apply_committed_offset(&next_offset(9))
                    .assured("the successor commits under the binding in force");
                let recorded = late.join().assured(MODEL_THREAD_JOINS);
                let read = ReplicatedKafkaOffsetState::read(&state);
                assert_eq!(read.next_offset("events", 0), Some(9));
                assert_eq!(lsm, 1 + u64::from(recorded));
                assert!(stopped.apply_committed_offset(&next_offset(6)).is_err());
                assert_eq!(read.next_offset("events", 0), Some(9));
            });
        }

        /// Whether the one replica of the offsets reported `revision`.
        fn is_held(state: &ReplicatedKafkaOffsetState, revision: u64) -> bool {
            let replicas = BTreeSet::from([confirming_node()]);
            let holding = state
                .replication()
                .with_progress(|progress| progress.holding(&replicas, revision));
            holding == replicas.len()
        }

        /// A unit's commits wait for its one replica while the node stops the unit for `reason`.
        /// The replica still reports the first position, which it was offered before, and reports
        /// nothing about the second.
        ///
        /// Both commits end, although no replica ever answers the second. A commit ends confirmed
        /// whenever the replica held its position before the wait, never without that replica, and
        /// every unconfirmed ending carries `reason`'s typed error.
        fn a_stop_meets_the_commits_that_wait_for_their_replica(reason: OffsetReplicaWaitEnd) {
            shuttle::future::block_on(async {
                let (state, unit) = running_unit_under(confirmed_by(&confirming_node()));
                let committing = nervix_primitives::task::spawn({
                    let state = state.clone();
                    let unit = unit.clone();
                    async move {
                        for offset in [1, 2] {
                            nervix_primitives::task::consume_budget().await;
                            let committed = unit
                                .apply_committed_offset(&next_offset(offset))
                                .assured("the node originates the offsets until the unit ended");
                            let held_before = is_held(&state, committed.lsm);
                            let outcome = unit.wait_for_replicas(&committed).await;
                            let confirmed = match &outcome {
                                Ok(()) => true,
                                Err(report) => {
                                    assert!(
                                        matches_reason(report.current_context(), reason),
                                        "expected {reason:?}, got {:?}",
                                        report.current_context()
                                    );
                                    false
                                }
                            };
                            assert!(
                                confirmed || !held_before,
                                "the confirmation of {offset} was dropped"
                            );
                            assert!(
                                !confirmed || is_held(&state, committed.lsm),
                                "nobody holds the confirmed {offset}"
                            );
                        }
                    }
                });
                let stopping = nervix_primitives::task::spawn(async move {
                    unit.end_waits_for_replicas(reason);
                });
                state.replication().record(&confirming_node(), 1);
                stopping.await.assured(MODEL_TASK_JOINS);
                committing.await.assured(MODEL_TASK_JOINS);
            });
        }

        /// The end of a taken-over unit's waits is never lost to a wait that registers meanwhile,
        /// never passes for the confirmation of a replica and never drops one that arrived.
        #[test]
        fn shuttle_a_stop_ends_every_wait_of_a_unit_another_node_took_over() {
            check_interleavings(|| {
                a_stop_meets_the_commits_that_wait_for_their_replica(
                    OffsetReplicaWaitEnd::Superseded,
                );
            });
        }

        /// Dropping a unit or ending its domain by an enforced stop ends every replica wait with
        /// its own typed reason, never losing a registration race, never passing an unconfirmed
        /// position for confirmed, and never dropping a confirmation that already arrived.
        #[test]
        fn shuttle_a_drop_or_enforced_stop_ends_every_wait_of_a_unit() {
            for reason in [
                OffsetReplicaWaitEnd::Dropped,
                OffsetReplicaWaitEnd::StopEnforced,
            ] {
                check_interleavings(move || {
                    a_stop_meets_the_commits_that_wait_for_their_replica(reason);
                });
            }
        }
    }
}
