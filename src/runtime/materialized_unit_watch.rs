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
    MaterializedUnitsAwaitedRequest, MaterializedUnitsAwaitedResponse,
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
    type Named = DomainNodeUnitRef;
    type Request = MaterializedUnitsAwaitedRequest;

    const ABOUT: &'static str = "the branches of materialized relay units";

    fn request(units: Vec<(Self::Named, Option<Self::Answer>)>) -> Self::Request {
        MaterializedUnitsAwaitedRequest {
            units: units
                .into_iter()
                .map(|(unit, known)| AwaitedMaterializedUnit {
                    domain: unit.entity.domain,
                    entity: unit.entity.node,
                    unit: unit.unit,
                    known,
                })
                .collect(),
        }
    }

    fn changed(
        response: MaterializedUnitsAwaitedResponse,
    ) -> Vec<(DomainNodeUnitRef, Self::Answer)> {
        response
            .changed
            .into_iter()
            .map(|change| {
                (
                    DomainNodeUnitRef::new(change.entity.in_domain(&change.domain), change.unit),
                    change.branches,
                )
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
    /// Joins the wait for the branches of the materialized relay unit `unit`, which `owner`,
    /// another node, owns. Absent while this node has no interconnect, when no other node can own
    /// a unit.
    pub(in crate::runtime) fn await_remote_materialized_unit(
        &self,
        owner: &ClusterNodeName,
        unit: &DomainNodeUnitRef,
    ) -> Option<RemoteMaterializedUnitWait> {
        self.await_remote_unit::<MaterializedUnitQuestion>(owner, unit.clone(), unit.clone())
    }

    /// Answers another node's `materialized_units_awaited` request: once the branches of one of
    /// its units differ from what it names, at once when they do now. A request answered while
    /// this node stops names no unit, so the asking node asks this node's next run instead. Only
    /// input that a `REQUIRED WAIT` dependency parks follows the answer, and no save waits for such
    /// input.
    pub(crate) async fn materialized_units_changed(
        &self,
        request: MaterializedUnitsAwaitedRequest,
    ) -> MaterializedUnitsAwaitedResponse {
        let units = request.units;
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
            for unit in &units {
                let branches =
                    self.observe_materialized_unit_branches(unit, &mut announcements, &mut held);
                if unit.known != Some(branches) {
                    changed.push(ChangedMaterializedUnit {
                        domain: unit.domain.clone(),
                        entity: unit.entity.clone(),
                        unit: unit.unit,
                        branches,
                    });
                }
            }
            if !changed.is_empty() {
                return MaterializedUnitsAwaitedResponse { changed };
            }
            let mut waits: Vec<Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>>> =
                Vec::new();
            for announced in announcements.iter_mut() {
                waits.push(Box::pin(async move {
                    announced.changed().await.discarded(
                        "a closed announcement belongs to a state this node no longer holds, and \
                         reading the unit again finds what replaced it",
                    );
                }));
            }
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

    /// Which branches this node's state of the awaited `unit` holds, after subscribing to each
    /// announcement that changes the answer: the unit's installed states in `announcements`, and in
    /// `held` the state it reads with the count of its branch changes it took before reading it.
    /// The state is the one this node's own assignment of the unit names now, so a unit whose
    /// relay was created again is answered from its current state.
    fn observe_materialized_unit_branches(
        &self,
        unit: &AwaitedMaterializedUnit,
        announcements: &mut Vec<watch::Receiver<u64>>,
        held: &mut Vec<(MaterializedRelayStateRead, u64)>,
    ) -> MaterializedUnitBranches {
        let unit_ref = DomainNodeUnitRef::new(unit.entity.in_domain(&unit.domain), unit.unit);
        let Some(publication) = self
            .inner
            .state_replication_routing
            .materialized_unit(&unit_ref)
        else {
            return MaterializedUnitBranches::Absent;
        };
        announcements.push(publication.installed_state_changes());
        let Ok(placement) = self.owner_state_placement_for_unit(
            &unit.domain,
            RuntimeStateKind::MaterializedRelay,
            unit.entity.kind,
            unit.entity.identifier.clone(),
            unit.unit,
            None,
        ) else {
            // No assignment of the unit is published here; the state assignment publications the
            // pass subscribed to announce the next one.
            return MaterializedUnitBranches::Absent;
        };
        let state = match self.inner.state_replication_routing.resolve(&placement) {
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
        let seen = state.held_branch_changes();
        let branches = state.held_branches();
        held.push((state, seen));
        MaterializedUnitBranches::Held {
            instance: branches.instance,
            branch_changes: branches.changes,
        }
    }
}
