//! Learning when the branches holding a row in a materialized relay unit another node owns change.
//!
//! Layer: data plane.
//! - **Owns.** The `materialized_units_awaited` question this node asks the owner of each
//!   materialized relay unit its parked `REQUIRED WAIT` reads wait on, and this node's answer when
//!   another node asks about the units it owns.
//! - **Depends on.** The held unit questions, the installed materialized relay states and their
//!   announcements, the state assignment publications and the node's save state.
//! - **Must not know.** Processors, branch tasks, batches, acknowledgements or why a read parked.
//!
//! The owner answers once the branches holding a row in a named unit differ from what the asking
//! node learned of them. The asking node then wakes that unit's parked reads, which read the unit
//! again, so a unit whose branches did not change is not read again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::pin::Pin;

use nervix_interconnect::{
    AwaitedMaterializedUnit, ChangedMaterializedUnit, MaterializedUnitBranches,
    MaterializedUnitsAwaitedRequest, MaterializedUnitsAwaitedResponse, StatePlacementEnvelope,
};

use super::{
    local_save::NodeSave,
    remote_unit_watch::{RemoteUnitQuestion, RemoteUnitWait, RemoteUnitWatches},
    *,
};

/// The question this node asks the owner of a materialized relay unit its parked reads wait on:
/// which branches hold a row in the unit's state there.
pub(in crate::runtime) struct MaterializedUnitQuestion;

impl RemoteUnitQuestion for MaterializedUnitQuestion {
    type Answer = MaterializedUnitBranches;
    type Named = StatePlacementEnvelope;
    type Request = MaterializedUnitsAwaitedRequest;

    const ABOUT: &'static str = "the branches of materialized relay units";

    fn request(units: Vec<(Self::Named, Option<Self::Answer>)>) -> Self::Request {
        MaterializedUnitsAwaitedRequest {
            units: units
                .into_iter()
                .map(|(placement, known)| AwaitedMaterializedUnit { placement, known })
                .collect(),
        }
    }

    fn changed(
        response: MaterializedUnitsAwaitedResponse,
    ) -> Vec<(DomainNodeUnitRef, Self::Answer)> {
        response
            .changed
            .into_iter()
            .filter_map(|change| {
                let placement = RuntimeStatePlacement::from_remote(change.placement).ok()?;
                Some((placement.unit_ref(), change.branches))
            })
            .collect()
    }

    fn watches(runtime: &Runtime) -> &RemoteUnitWatches<Self> {
        &runtime.inner.materialized_unit_watches
    }
}

/// One wait for the branches of a materialized relay unit another node owns.
pub(in crate::runtime) type RemoteMaterializedUnitWait = RemoteUnitWait<MaterializedUnitQuestion>;

impl Runtime {
    /// Joins the wait for the branches of `placement`'s unit, which `owner`, another node, owns.
    /// Absent while this node has no interconnect, when no other node can own a unit.
    pub(in crate::runtime) fn await_remote_materialized_unit(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
    ) -> Option<RemoteMaterializedUnitWait> {
        self.await_remote_unit::<MaterializedUnitQuestion>(
            owner,
            placement.unit_ref(),
            placement.to_remote(),
        )
    }

    /// Answers another node's `materialized_units_awaited` request: once the branches of one of
    /// its units differ from what it names, at once when they do now. A request answered while
    /// this node stops names no unit, so the asking node asks this node's next run instead.
    pub(crate) async fn materialized_units_changed(
        &self,
        request: MaterializedUnitsAwaitedRequest,
    ) -> MaterializedUnitsAwaitedResponse {
        let units = request
            .units
            .into_iter()
            .filter_map(|unit| {
                let placement = RuntimeStatePlacement::from_remote(unit.placement.clone()).ok()?;
                Some((unit, placement))
            })
            .collect::<Vec<_>>();
        let mut assignments = self.state_assignment_publications();
        let mut saves = self.inner.node_save.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            assignments.borrow_and_update();
            if *saves.borrow_and_update() != NodeSave::Serving {
                return MaterializedUnitsAwaitedResponse {
                    changed: Vec::new(),
                };
            }
            let mut announcements = Vec::new();
            let mut held = Vec::new();
            let mut changed = Vec::new();
            for (unit, placement) in &units {
                let branches = self.observe_materialized_unit_branches(
                    placement,
                    &mut announcements,
                    &mut held,
                );
                if unit.known != Some(branches) {
                    changed.push(ChangedMaterializedUnit {
                        placement: unit.placement.clone(),
                        branches,
                    });
                }
            }
            if !changed.is_empty() {
                return MaterializedUnitsAwaitedResponse { changed };
            }
            let mut waits = announcements
                .iter_mut()
                .map(|announced| {
                    Box::pin(async move {
                        announced.changed().await.discarded(
                            "a closed announcement belongs to a state this node no longer holds, \
                             and reading the unit again finds what replaced it",
                        );
                    })
                        as Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>>
                })
                .collect::<Vec<_>>();
            for (state, seen) in &held {
                waits.push(Box::pin(state.held_branches_changed_since(*seen)));
            }
            waits.push(Box::pin(async {
                if assignments.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }));
            waits.push(Box::pin(async {
                if saves.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }));
            futures_util::future::select_all(waits).await;
        }
    }

    /// Which branches this node's state of `placement`'s unit holds, after subscribing to each
    /// announcement that changes the answer: the unit's installed states in `announcements`, and in
    /// `held` the state it reads with the branch generation it took before reading it.
    fn observe_materialized_unit_branches(
        &self,
        placement: &RuntimeStatePlacement,
        announcements: &mut Vec<watch::Receiver<u64>>,
        held: &mut Vec<(MaterializedRelayStateRead, u64)>,
    ) -> MaterializedUnitBranches {
        let Some(publication) = self
            .inner
            .state_replication_routing
            .materialized_unit(&placement.unit_ref())
        else {
            return MaterializedUnitBranches::Absent;
        };
        announcements.push(publication.installed_state_changes());
        let state = match self.inner.state_replication_routing.resolve(placement) {
            Some(route) => match route.state().as_deref() {
                Some(state_replication::routing::ReplicatedState::MaterializedRelay(state)) => {
                    Some(ReplicatedMaterializedRelayState::read(state))
                }
                _ => None,
            },
            None => None,
        };
        let Some(state) = state else {
            return MaterializedUnitBranches::Absent;
        };
        let seen = state.held_branch_generation();
        let branches = state.held_branches();
        held.push((state, seen));
        MaterializedUnitBranches::Held {
            instance: branches.instance,
            branch_generation: branches.branch_generation,
        }
    }
}
