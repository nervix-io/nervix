//! Which domains go on without this stopping node while it saves what it holds.
//!
//! Layer: control plane.
//!
//! - **Owns.** Judging which domains other nodes go on running once this one is gone, and telling
//!   this node's save of every change for as long as the save runs.
//! - **Depends on.** The member runs placement counts on, the live nodes, the voters that stay, the
//!   committed schedule and the save the runtime runs.
//! - **Must not know.** What the save does with the answer, or how a unit moves.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, convert::Infallible};

use meticulous::ResultExt as _;
use nervix_consensus::RaftTopologyWatcher;
use nervix_models::{ClusterNodeName, ClusterSchedule, DomainName};
use nervix_primitives::sync::watch;
use tracing::info;

use super::{SessionServiceImpl, ShutdownReleaseQuorum};
use crate::{
    cluster::ClusterStateWatcher,
    runtime::{DomainsElsewhere, LocalSaveReport},
};

/// Everything the judgment reads, followed from before its first reading.
struct ElsewhereInputs<'a> {
    cluster: ClusterStateWatcher<'a>,
    topology: RaftTopologyWatcher,
    placement: watch::Receiver<u64>,
    schedule: watch::Receiver<u64>,
}

impl ElsewhereInputs<'_> {
    /// Waits until a node joins, leaves, stops or falls silent, until a node's part in placement
    /// changes, or until a unit runs elsewhere.
    async fn change(&mut self) {
        let Self {
            cluster,
            topology,
            placement,
            schedule,
        } = self;
        let topology_change = async {
            if !topology.changed().await {
                // Raft stopped on this node, so the members it knows stay as they are.
                std::future::pending::<()>().await;
            }
        };
        nervix_primitives::select! {
            () = cluster.wait_for_change_or_next_unavailability() => {}
            () = topology_change => {}
            changed = placement.changed() => changed.assured(
                "this node's consensus handle holds the sender that announces placement inputs",
            ),
            changed = schedule.changed() => changed.assured(
                "this node's consensus handle holds the sender that announces schedules",
            ),
        }
    }
}

impl SessionServiceImpl {
    /// Runs the save of this stopping node and, for as long as it runs, tells it which domains
    /// other nodes go on running. That decides what the save does with the records that wait for an
    /// emitter whose destination is down.
    pub(super) async fn save_beside_other_nodes(&self) -> LocalSaveReport {
        // Subscribed before the first reading, so a change after it is followed.
        let inputs = ElsewhereInputs {
            cluster: self.inner.cluster.subscribe_state_changes().await,
            topology: self.inner.consensus.subscribe_topology(),
            placement: self.inner.consensus.subscribe_placement_inputs(),
            schedule: self.inner.consensus.subscribe_schedule(),
        };
        let elsewhere = self.domains_elsewhere().await;
        info!(
            elsewhere = ?elsewhere,
            "judged which domains other nodes go on running while this node saves what it holds"
        );
        // Beginning the save marks the node with the first reading, so nothing overwrites a later
        // one.
        let save = self.inner.runtime.begin_local_save(elsewhere.clone());
        let saving = self
            .inner
            .runtime_admission
            .save_ending_installations(save, &self.inner.drain_support_shutdown);
        nervix_primitives::select! {
            report = saving => report,
            never = self.follow_domains_elsewhere(inputs, elsewhere.clone()) => match never {},
        }
    }

    /// Tells the save this node runs which domains go on elsewhere each time that differs from what
    /// it was `told` last, until the caller drops this.
    async fn follow_domains_elsewhere(
        &self,
        mut inputs: ElsewhereInputs<'_>,
        mut told: DomainsElsewhere,
    ) -> Infallible {
        loop {
            nervix_primitives::task::consume_budget().await;
            inputs.change().await;
            let elsewhere = self.domains_elsewhere().await;
            if elsewhere == told {
                continue;
            }
            info!(
                elsewhere = ?elsewhere,
                "the domains other nodes go on running changed while this node saves what it holds"
            );
            self.inner.runtime.mark_node_saving(elsewhere.clone());
            told = elsewhere;
        }
    }

    /// Which domains other nodes go on running once this stopping node is gone.
    ///
    /// A node that left before this one heard that it stops counts until the node-unavailability
    /// interval shows that it is gone, which costs the save that time at most.
    async fn domains_elsewhere(&self) -> DomainsElsewhere {
        let local_node_id = self.inner.consensus.local_node_id();
        let none_departed = BTreeSet::new();
        let replacement_exists = self
            .shutdown_replacement_exists(local_node_id, &none_departed)
            .await;
        let quorum = self
            .shutdown_release_quorum(local_node_id, &none_departed)
            .await;
        if units_find_next_owners(replacement_exists, quorum) {
            return DomainsElsewhere::Every;
        }
        let availability = self.inner.cluster.availability_state().await;
        let mut staying_node_ids = availability.staying_node_ids();
        staying_node_ids.remove(local_node_id);
        let schedule = self.inner.consensus.current_schedule().await;
        DomainsElsewhere::Only(domains_run_on(&schedule, &staying_node_ids))
    }
}

/// Whether units of nodes that leave with this stopping one still find another owner: a node has to
/// stay that can take new work, and enough voters to commit that it does.
pub(super) fn units_find_next_owners(
    replacement_exists: bool,
    quorum: ShutdownReleaseQuorum,
) -> bool {
    match quorum {
        ShutdownReleaseQuorum::Staying => replacement_exists,
        ShutdownReleaseQuorum::Leaving => false,
    }
}

/// The domains of `schedule` that `nodes` run a part of. A cordoned node takes no new work, but it
/// goes on running what it has.
///
/// An ingestor that runs on every cluster node, such as an endpoint's, is no such part. It only takes
/// input in for relays, and where those relays run decides whether the domain goes on.
pub(super) fn domains_run_on(
    schedule: &ClusterSchedule,
    nodes: &BTreeSet<ClusterNodeName>,
) -> BTreeSet<DomainName> {
    let mut domains = BTreeSet::new();
    for (domain, scheduled) in &schedule.domains {
        for placed in scheduled.nodes() {
            if placed.node.executes_on_every_cluster_node() {
                continue;
            }
            let runs_there = placed
                .execution_nodes()
                .iter()
                .any(|node| nodes.contains(node));
            if runs_there {
                domains.insert(domain.clone());
                break;
            }
        }
    }
    domains
}
