//! Which run of each node gossip calls live, and which nodes run anew.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The live runs of one publication, the publication that began to name each, and the
//!   wait for a node to run anew.
//! - **Depends on.** The runs the membership task finds live, and its announcement of each
//!   publication.
//! - **Must not know.** Runtime state, replicas, schedules, or what an earlier run left behind.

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
        reason = "gossip membership coordinates topology outside record processing"
    )
)]

use std::collections::BTreeMap;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName};
use nervix_primitives::sync::{StdArc, watch};

use super::SubscriptionInterestPublication;

/// The run gossip calls live of each node, as one publication of the member list names them.
#[derive(Default)]
pub(super) struct LiveRuns {
    /// The number of this publication. Each one has the number after the one it replaces.
    publication: u64,
    runs: BTreeMap<ClusterNodeName, LiveRun>,
}

/// One run gossip calls live.
#[derive(Clone, Copy)]
struct LiveRun {
    incarnation: ClusterNodeIncarnation,
    /// The publication that began to name this run. A run that is named again after another one, or
    /// after none, begins anew. So a reader that missed what was named in between still finds that
    /// something was.
    named_since: u64,
}

impl LiveRuns {
    /// The publication that replaces this one and names `runs`.
    pub(super) fn replaced_by(
        &self,
        runs: BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Self {
        let publication = self
            .publication
            .checked_add(1)
            .assured("a node publishes its member list fewer than 2^64 times");
        let mut live = BTreeMap::new();
        for (node, incarnation) in runs {
            let named_since = match self.runs.get(&node) {
                Some(named) if named.incarnation == incarnation => named.named_since,
                Some(_) | None => publication,
            };
            live.insert(
                node,
                LiveRun {
                    incarnation,
                    named_since,
                },
            );
        }
        Self {
            publication,
            runs: live,
        }
    }

    /// Whether this publication names exactly `runs`.
    pub(super) fn names(&self, runs: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>) -> bool {
        self.runs.len() == runs.len()
            && runs
                .iter()
                .all(|(node, incarnation)| self.run_of(node) == Some(*incarnation))
    }

    /// The run of `node` this publication names.
    pub(super) fn run_of(&self, node: &ClusterNodeName) -> Option<ClusterNodeIncarnation> {
        self.runs.get(node).map(|run| run.incarnation)
    }

    /// The runs this publication names and the one numbered `seen` did not, together with those
    /// that were not named for a while in between.
    fn begun_after(&self, seen: u64) -> Vec<ClusterNodeIdentity> {
        let mut begun = Vec::new();
        for (node, run) in &self.runs {
            if run.named_since > seen {
                begun.push(ClusterNodeIdentity::new(node.clone(), run.incarnation));
            }
        }
        begun
    }
}

/// Follows the runs the member list names, for the one task that acts on a node that runs anew.
pub(crate) struct LiveRunsWatch {
    published: StdArc<SubscriptionInterestPublication>,
    changes: watch::Receiver<()>,
    /// The publication this watch looked at last, or the empty one before the first.
    seen: u64,
}

impl LiveRunsWatch {
    pub(super) fn new(published: StdArc<SubscriptionInterestPublication>) -> Self {
        let changes = published.changed.subscribe();
        Self {
            published,
            changes,
            seen: LiveRuns::default().publication,
        }
    }

    /// Resolves with the runs the member list began to name since the last look and names now, one
    /// for each node that joined, runs anew, or came back.
    ///
    /// Each time the member list begins to name a run, that run is reported once the list names it,
    /// unless the list stops naming it before this looks. So whoever reads
    /// [`super::ClusterHandle::live_node_incarnation`] after the report finds that run, or what the
    /// member list says since.
    pub(crate) async fn started(&mut self) -> Vec<ClusterNodeIdentity> {
        loop {
            nervix_primitives::task::consume_budget().await;
            // The publication announces the runs once they are in place. So the announcements so
            // far are marked before the runs are read, and one after the read wakes the wait.
            self.changes.mark_unchanged();
            let started = {
                let live = self.published.live_runs.load();
                let started = live.begun_after(self.seen);
                self.seen = live.publication;
                started
            };
            if !started.is_empty() {
                return started;
            }
            self.changes.changed().await.assured(
                "this watch holds the publication of the live runs, and with it the change \
                 sender, for as long as it lives",
            );
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests which published runs the watch reports as started"
    )
)]
mod tests {
    use std::time::Duration;

    use nervix_primitives::time::timeout;

    use super::*;
    use crate::runtime::SubscriptionInterestIndex;

    /// How long a test waits for a report it expects before it fails instead of hanging.
    const PATIENCE: Duration = Duration::from_secs(10);

    fn run(node: &str, incarnation: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            ClusterNodeName::parse(node)
                .assured("the test node names satisfy the cluster-node grammar"),
            ClusterNodeIncarnation::new(incarnation),
        )
    }

    /// The membership task's publication of `runs` as the runs that are live.
    fn publish(publication: &SubscriptionInterestPublication, runs: &[ClusterNodeIdentity]) {
        let live = runs
            .iter()
            .map(|run| (run.node_id().clone(), run.incarnation()))
            .collect();
        publication.install(SubscriptionInterestIndex::default(), live);
    }

    /// What the watch reports next.
    async fn started(watch: &mut LiveRunsWatch) -> Vec<ClusterNodeIdentity> {
        timeout(PATIENCE, watch.started())
            .await
            .assured("the runs published before the wait began are reported")
    }

    #[nervix_primitives::test]
    async fn a_node_is_reported_as_it_joins_and_as_it_runs_anew() {
        let publication = StdArc::new(SubscriptionInterestPublication::new());
        let mut watch = LiveRunsWatch::new(publication.clone());
        publish(&publication, &[run("node-1", 3), run("node-2", 5)]);
        assert_eq!(
            started(&mut watch).await,
            [run("node-1", 3), run("node-2", 5)]
        );

        // Another publication names the same runs, and one after it a later run of one node.
        publish(&publication, &[run("node-1", 3), run("node-2", 5)]);
        publish(&publication, &[run("node-1", 3), run("node-2", 8)]);
        assert_eq!(started(&mut watch).await, [run("node-2", 8)]);
    }

    /// A clock that steps back while a node restarts gives the later run the lower incarnation.
    #[nervix_primitives::test]
    async fn a_later_run_with_a_lower_incarnation_is_reported() {
        let publication = StdArc::new(SubscriptionInterestPublication::new());
        let mut watch = LiveRunsWatch::new(publication.clone());
        publish(&publication, &[run("node-2", 5)]);
        assert_eq!(started(&mut watch).await, [run("node-2", 5)]);

        publish(&publication, &[run("node-2", 4)]);
        assert_eq!(started(&mut watch).await, [run("node-2", 4)]);
    }

    /// A watch that finds a node gone at one look reports it at the next one that finds it back.
    #[nervix_primitives::test]
    async fn a_node_that_comes_back_is_reported_again() {
        let publication = StdArc::new(SubscriptionInterestPublication::new());
        let mut watch = LiveRunsWatch::new(publication.clone());
        publish(&publication, &[run("node-1", 3), run("node-2", 5)]);
        assert_eq!(started(&mut watch).await.len(), 2);

        publish(&publication, &[run("node-1", 4)]);
        assert_eq!(started(&mut watch).await, [run("node-1", 4)]);
        publish(&publication, &[run("node-1", 4), run("node-2", 5)]);
        assert_eq!(started(&mut watch).await, [run("node-2", 5)]);
    }

    /// The member list names the run before for a moment, all between two looks of the watch. What
    /// that run said in the moment counted, so the present one is reported again.
    #[nervix_primitives::test]
    async fn a_run_named_again_after_another_is_reported_again() {
        let publication = StdArc::new(SubscriptionInterestPublication::new());
        let mut watch = LiveRunsWatch::new(publication.clone());
        publish(&publication, &[run("node-1", 3), run("node-2", 8)]);
        assert_eq!(started(&mut watch).await.len(), 2);

        publish(&publication, &[run("node-1", 3), run("node-2", 5)]);
        publish(&publication, &[run("node-1", 3), run("node-2", 8)]);
        assert_eq!(started(&mut watch).await, [run("node-2", 8)]);
    }
}
