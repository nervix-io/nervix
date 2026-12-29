//! A graph written in Plexus and run on one node, for tests that follow rows through all of it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Building a running domain from the text of its statements on a cluster of one node,
//!   sending a row into one of its relays for a source that waits for the answer, and replacing
//!   parts of the graph by new ones of the same kind.
//! - **Depends on.** The registry's Plexus examples and its order of a swap's stops, the production
//!   rebuild and swap of a domain and the runtime's test fixtures.
//! - **Must not know.** What a test expects of the graph, or how an application or an outside system
//!   reads it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::registry::test_fixtures::example_graph_models;

/// A domain that runs on a cluster of one node.
pub(super) struct RunningGraph {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) scheduled: ScheduledDomain,
}

impl RunningGraph {
    /// Runs the domain that `statements` declare. `name` says whose graph it is.
    pub(super) async fn start(name: &str, statements: &str) -> Self {
        let runtime = Runtime::default();
        attach_loopback_cluster(&runtime, &Self::node()).await;
        Self::start_on(runtime, name, statements).await
    }

    /// Runs the domain as [`Self::start`] does on `runtime`, which belongs to a cluster as
    /// [`Self::node`].
    pub(super) async fn start_on(runtime: Runtime, name: &str, statements: &str) -> Self {
        let scheduled = Self::schedule_of(name, statements);
        let domain = scheduled.domain().clone();
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        runtime
            .rebuild_domain_from_schedule(&Self::node(), &domain, Some(scheduled.clone()), true)
            .await
            .assured("the graph builds a running domain");
        Self {
            runtime,
            domain,
            scheduled,
        }
    }

    /// The graph that `statements` declare, all of it on [`Self::node`]. `name` says whose graph it
    /// is.
    pub(super) fn schedule_of(name: &str, statements: &str) -> ScheduledDomain {
        let (domain, models) = example_graph_models(name, statements);
        let nodes = models.into_iter().map(scheduled_model).collect::<Vec<_>>();
        ScheduledDomain::new(domain, nodes, Vec::new())
    }

    /// The node every graph runs on.
    pub(super) fn node() -> ClusterNodeName {
        ClusterNodeName::parse("node-1").assured("the test node is an identifier-shaped literal")
    }

    /// The revision that runs the graph as it is.
    pub(super) fn revision(&self) -> Arc<ExecutionRevision> {
        ExecutionRevision::from_scheduled(&self.scheduled)
            .assured("a graph that runs schedules a complete revision")
    }

    /// The change that puts a new part of the same kind in the place of each of `parts`, with the
    /// stop order the registry decides for it. `parts` are in node order.
    pub(super) fn replacement_of(&self, parts: Vec<NodeRef>) -> EntitySwapExecution {
        let schedule = &self.scheduled.schedule;
        let held = crate::registry::entity_pause_relays_for_schedule(schedule, &parts);
        EntitySwapExecution {
            stop_order: crate::registry::SwapStopOrder::plan(schedule, &parts, &held),
            entities: parts,
            reassignments: Vec::new(),
            dynamic_updates: Vec::new(),
            state_purges: BTreeMap::new(),
            gate_relays: Vec::new(),
            forced_recovery_relays: Vec::new(),
            state_left_behind: crate::registry::StateLeftBehind::default(),
        }
    }

    /// Replaces `parts`, which are in node order, as an installation of this node does.
    pub(super) async fn replace(&self, parts: Vec<NodeRef>) {
        self.runtime
            .swap_scheduled_nodes(&self.domain, self.revision(), &self.replacement_of(parts))
            .await
            .expect("the swap replaces every part");
    }

    /// The relays the domain runs now, with the state they keep.
    pub(super) fn routing(&self) -> StdArc<DomainRoutingSnapshot> {
        self.runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the domain keeps its execution installed while a test looks at it")
            .routing
            .published_snapshot()
    }

    /// Sends one row into `relay` and returns what its source hears once every reader of the relay
    /// answered for it.
    pub(super) async fn enter(&self, relay: &str, row: RuntimeRow) -> AckCompletion {
        let relay = named::<RelayName>(relay);
        let routing = self.routing();
        let schema = routing
            .relay_schemas
            .get(&relay)
            .assured("the graph declares the relay a test writes to");
        let services = routing
            .relay_services
            .get(&relay)
            .assured("the graph declares the relay a test writes to");
        let (acks, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(schema.clone(), None, row, acks.clone())
            .assured("the row has the relay's fields");
        self.runtime
            .ingest_stream_boundary_message(&self.domain, &relay, services, &batch)
            .await
            .expect("an open relay takes the row");
        acks.ack_success();
        completion
    }
}
