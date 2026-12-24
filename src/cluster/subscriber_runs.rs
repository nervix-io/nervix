//! Which runs' subscription interests a relay owner on this node serves although gossip does not
//! call them live.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The runs this node's own probes still find present, by peer health or by the member
//!   records, the ones among them gossip does not list, what those last advertised, and the wait
//!   for another set of runs to be present.
//! - **Depends on.** The peer-health and run-probe channels the cluster handle publishes, the
//!   interval both are judged by, and Chitchat's retained node states.
//! - **Must not know.** Relays, sessions, schedules or the index the interests are published in.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "gossip membership and management health coordinate topology outside record \
                  processing"
    )
)]

use std::{
    collections::{BTreeMap, btree_map::Entry},
    time::Duration,
};

use chitchat::{ChitchatId, NodeState};
use nervix_interconnect::RunProbes;
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{StdArc, watch},
    time::Instant,
};

use super::{
    ChitchatState, KEY_TERMINATING, PeerHealthStateSnapshot, cluster_node_identity,
    effective_peer_health, membership, peer_health_watcher::PeerHealthStateWatcher,
    run_probes::PresentRunsWatcher,
};

/// What this node's own probes found, as the membership task reads it.
pub(super) struct RunPresence {
    pub(super) peer_health: watch::Sender<PeerHealthStateSnapshot>,
    pub(super) run_probes: watch::Sender<RunProbes>,
    /// The interval both are judged by: a run silent for all of it is no longer present.
    pub(super) interval: StdArc<ArcSwap<Duration>>,
}

impl RunPresence {
    /// The run each node is present as: the latest one a probe reached or failed to reach for less
    /// than the interval, whatever gossip says of it.
    fn present(&self) -> BTreeMap<ClusterNodeName, ClusterNodeIncarnation> {
        let interval = **self.interval.load();
        let observed = effective_peer_health(&self.peer_health, interval).recently_observed_runs();
        let recorded = self
            .run_probes
            .borrow()
            .present_runs(Instant::now(), interval);
        latest_runs(observed.into_iter().chain(recorded))
    }

    /// The states of the runs that are present though `heard`, the nodes gossip calls live, lists
    /// neither them nor a later run of their node. Each state is what the run last advertised.
    ///
    /// A run that advertised it is terminating is left out: once gossip stops hearing it, it has
    /// left as planned, and nothing is held back for it.
    pub(super) async fn unheard(
        &self,
        chitchat: &ChitchatState,
        heard: &BTreeMap<ChitchatId, NodeState>,
    ) -> BTreeMap<ChitchatId, NodeState> {
        let unheard = unheard_runs(heard, self.present());
        if unheard.is_empty() {
            return BTreeMap::new();
        }
        let chitchat = chitchat.lock().await;
        last_advertised(chitchat.node_states(), &unheard)
    }

    /// Subscribes to the changes of who is present. A caller subscribes before it reads.
    pub(super) fn watch(&self) -> RunPresenceWatcher<'_> {
        RunPresenceWatcher {
            peer_health: PeerHealthStateWatcher::new(self.peer_health.subscribe(), &self.interval),
            present_runs: PresentRunsWatcher::new(self.run_probes.subscribe(), &self.interval),
        }
    }
}

/// Waits for other runs to be present than when its caller last read them.
pub(super) struct RunPresenceWatcher<'a> {
    peer_health: PeerHealthStateWatcher<'a>,
    present_runs: PresentRunsWatcher<'a>,
}

impl RunPresenceWatcher<'_> {
    /// Waits until a probe's result, a member's record, or the end of a run's interval may have
    /// changed who is present. A wait given up keeps what it has not reported for the next one.
    pub(super) async fn wait_for_change(&mut self) {
        nervix_primitives::select! {
            () = self.peer_health.wait_for_change_or_next_transition() => {}
            () = self.present_runs.wait_for_change() => {}
        }
    }
}

/// The latest of `runs` for each node.
fn latest_runs(
    runs: impl IntoIterator<Item = ClusterNodeIdentity>,
) -> BTreeMap<ClusterNodeName, ClusterNodeIncarnation> {
    let mut latest = BTreeMap::new();
    for run in runs {
        match latest.entry(run.node_id().clone()) {
            Entry::Vacant(entry) => {
                entry.insert(run.incarnation());
            }
            Entry::Occupied(mut entry) => {
                if run.incarnation() > *entry.get() {
                    entry.insert(run.incarnation());
                }
            }
        }
    }
    latest
}

/// The runs of `present` that `heard` does not list, neither themselves nor a later run.
fn unheard_runs(
    heard: &BTreeMap<ChitchatId, NodeState>,
    mut present: BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
) -> BTreeMap<ClusterNodeName, ClusterNodeIncarnation> {
    let heard = membership::live_incarnations(heard);
    present.retain(|node, incarnation| match heard.get(node) {
        Some(live) => live < incarnation,
        None => true,
    });
    present
}

/// What each of `runs` last advertised according to `known`, except those that are terminating.
fn last_advertised(
    known: &BTreeMap<ChitchatId, NodeState>,
    runs: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
) -> BTreeMap<ChitchatId, NodeState> {
    let mut states = BTreeMap::new();
    for (chitchat_id, state) in known {
        let Some(identity) = cluster_node_identity(chitchat_id) else {
            continue;
        };
        if runs.get(identity.node_id()) != Some(&identity.incarnation())
            || state.get(KEY_TERMINATING).is_some()
        {
            continue;
        }
        states.insert(chitchat_id.clone(), state.clone());
    }
    states
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
