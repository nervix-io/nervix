//! What a try to publish a partition topology reads beside the topics, and which of it decides how
//! the try ends.
//!
//! Layer: control plane.
//! - **Owns.** The capture of those inputs, what makes two captures decide the same, and the
//!   announcements of a change of any of them.
//! - **Depends on.** The leadership, the committed planning inputs, the member runs placement
//!   counts on, and what announces a change of each.
//! - **Must not know.** The topics and their brokers, why a try failed, or what a change allows.
//!
//! The committed inputs carry more than a publication depends on. An edit of labels, another
//! resource version, and a WASM guest that resets its state all change the domain's records, and a
//! failed publication would fail again after each of them. So the comparison names every part of a
//! schedule, and says of each whether it counts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "captures what a topology publication is planned from on the leader"
    )
)]

use std::future::pending;

use nervix_consensus::{DomainPlanningInputs, LeaderTenure, RaftTopologyWatcher};
use nervix_interconnect::RunProbes;
use nervix_models::{
    ClusterNodeName, DomainName, DomainPlacement, DomainSchedule, NodeRef, OwnershipTransition,
    ScheduledDomain, ScheduledUnit, Unit,
};
use nervix_primitives::{sync::watch, time::Instant};

use super::retry::{DecidingInputs, InputChanges};
use crate::{
    application::{
        completion::RunsWithoutGraphs, maintenance::PassInputs, member_runs::MemberRuns,
        node_loss::until_silence_transition, session_service::SessionServiceImpl,
    },
    cluster::{ClusterHandle, LiveNodeWatcher},
};

/// What a try reads on this node beside the topics: the leadership it commits under, the committed
/// inputs its plan is made from, and the member runs that plan counts on.
#[derive(Debug, Clone)]
pub(super) struct ClusterInputs {
    pub(super) tenure: LeaderTenure,
    pub(super) committed: DomainPlanningInputs,
    pub(super) runs: MemberRuns,
}

impl ClusterInputs {
    /// The inputs a try in `domain` would read now, or `None` while this node knows no leader.
    pub(super) async fn read(service: &SessionServiceImpl, domain: &DomainName) -> Option<Self> {
        let tenure = service.inner.consensus.current_leader_tenure()?;
        let committed = service.inner.consensus.domain_planning_inputs(domain).await;
        let runs = service.member_runs().await;
        Some(Self {
            tenure,
            committed,
            runs,
        })
    }
}

impl DecidingInputs for ClusterInputs {
    fn decide_as(&self, other: &Self) -> bool {
        let Self {
            tenure,
            committed,
            runs,
        } = self;
        // The resources of the domain are left out: a publication binds none.
        tenure == &other.tenure
            && runs == &other.runs
            && committed.parameters() == other.committed.parameters()
            && committed.state() == other.committed.state()
            && committed.topology() == other.committed.topology()
            && schedules_decide_alike(committed.scheduled(), other.committed.scheduled())
    }
}

/// Whether a publication from either of two committed schedules plans the same layout, holds the
/// same graph nodes and hands the same state over.
fn schedules_decide_alike(one: Option<&ScheduledDomain>, other: Option<&ScheduledDomain>) -> bool {
    let (one, other) = match (one, other) {
        (Some(one), Some(other)) => (one, other),
        (None, None) => return true,
        (Some(_), None) | (None, Some(_)) => return false,
    };
    let ScheduledDomain {
        schedule,
        placement,
    } = one;
    let DomainSchedule {
        domain,
        // Compared by definition, which holds no labels.
        nodes: _,
        placement_groups,
        partition_epochs,
        partition_topology,
    } = schedule;
    domain == &other.schedule.domain
        && schedule
            .nodes_defined_otherwise_than(&other.schedule)
            .is_empty()
        && placement_groups == &other.schedule.placement_groups
        && partition_epochs == &other.schedule.partition_epochs
        && partition_topology == &other.schedule.partition_topology
        && PlacedUnit::all(placement).eq(PlacedUnit::all(&other.placement))
}

/// Where one unit runs and how it came there: what a publication plans with and hands over from.
#[derive(Debug, PartialEq, Eq)]
struct PlacedUnit<'a> {
    node: &'a NodeRef,
    unit: Unit,
    primary_node: Option<&'a ClusterNodeName>,
    assigned_nodes: &'a [ClusterNodeName],
    ownership_transition: Option<&'a OwnershipTransition>,
}

impl<'a> PlacedUnit<'a> {
    fn all(placement: &'a DomainPlacement) -> impl Iterator<Item = Self> {
        placement.nodes().flat_map(|(node, placed)| {
            placed
                .units
                .iter()
                .map(move |(unit, scheduled)| Self::of(node, *unit, scheduled))
        })
    }

    fn of(node: &'a NodeRef, unit: Unit, scheduled: &'a ScheduledUnit) -> Self {
        let ScheduledUnit {
            primary_node,
            assigned_nodes,
            ownership_transition,
            // A guest's resets and recoveries change what its unit holds, not where it runs. Its
            // host commits them while the guest works, and the flush of a try can cause one.
            wasm_state_generations: _,
            wasm_state_reset: _,
            wasm_state_recoveries: _,
        } = scheduled;
        Self {
            node,
            unit,
            primary_node: primary_node.as_ref(),
            assigned_nodes,
            ownership_transition: ownership_transition.as_ref(),
        }
    }
}

/// The announcements of every input that decides in [`ClusterInputs`].
pub(super) struct ClusterInputChanges<'a> {
    cluster: &'a ClusterHandle,
    committed: PassInputs,
    leadership: RaftTopologyWatcher,
    probes: watch::Receiver<RunProbes>,
    /// The runs that could not build the committed graphs, on which no plan counts.
    without_graphs: watch::Receiver<RunsWithoutGraphs>,
    advertised: LiveNodeWatcher,
    /// When the standing of a run next changes by silence alone, as the changes were last marked
    /// seen.
    silence: Option<Instant>,
}

impl<'a> ClusterInputChanges<'a> {
    pub(super) async fn subscribe(service: &'a SessionServiceImpl) -> Self {
        let consensus = &service.inner.consensus;
        let cluster = &*service.inner.cluster;
        Self {
            cluster,
            committed: PassInputs::new(vec![
                consensus.subscribe_schedule(),
                consensus.subscribe_domains(),
                consensus.subscribe_cluster_parameters(),
                consensus.subscribe_membership_inputs(),
                consensus.subscribe_placement_inputs(),
            ]),
            leadership: consensus.subscribe_topology(),
            probes: cluster.subscribe_run_probes(),
            without_graphs: service
                .inner
                .application_progress
                .subscribe_incarnations_without_graphs(),
            advertised: cluster.watch_live_nodes().await,
            silence: cluster.next_run_transition(),
        }
    }
}

impl InputChanges for ClusterInputChanges<'_> {
    fn mark_seen(&mut self) {
        self.committed.mark_seen();
        self.leadership.mark_seen();
        self.probes.mark_unchanged();
        self.without_graphs.mark_unchanged();
        self.advertised.mark_seen();
        self.silence = self.cluster.next_run_transition();
    }

    async fn changed(&mut self) {
        let open = nervix_primitives::select! {
            () = self.committed.changed() => true,
            open = self.leadership.changed() => open,
            probed = self.probes.changed() => probed.is_ok(),
            refused = self.without_graphs.changed() => refused.is_ok(),
            open = self.advertised.changed() => open,
            () = until_silence_transition(self.silence) => true,
        };
        if !open {
            // The owner of this input stops with the node, which ends the watcher too.
            pending::<()>().await;
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
