//! What a session is told without asking.
//!
//! Layer: edges.
//!
//! - **Owns.** The unsolicited events of one session and when they are sent: server notices and
//!   runtime errors, leadership as the serving node observes it, the domain list, and the cluster
//!   summary and live snapshot of the domain the session selected. It also ends a console session
//!   whose node does not lead, and keeps one its node serves open while no leader is known.
//! - **Depends on.** The node's leadership publication, consensus observation, the registry,
//!   resource catalog and runtime statistics a snapshot reads, the control semaphore a large
//!   snapshot is serialized behind, and the client wire contract.
//! - **Must not know.** How a transport carries frames, or anything about requests.
//!
//! Every session receives leadership first, then the domain list, then both again whenever they
//! change. The list names the operations that wait on each domain. A running `SYNC` is one of them
//! only on the leader, which runs it. Observations of one domain are opt-in: a session that selected a domain receives its
//! cluster summary and snapshot at once and then periodically, and a session that selected none
//! receives neither.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU64};

use arch_into::ArchInto as _;
use error_stack::ResultExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    ClusterObserved, DomainEntity, DomainInfo, DomainSnapshotObserved, DomainsObserved,
    EncodedFrame, LeaderRedirect as WireLeaderRedirect, LeaderWriteReady, Leadership,
    LeadershipObserved, NoticeKind, NoticeLevel, ServerFrame, ServerNotice, SessionEndReason,
    SessionLimits, WaitingOperation,
};
use nervix_dataflow_graph::DataflowGraph;
use nervix_execution::{CpuForm, CpuSemaphore, MemoryClass};
use nervix_models::{DomainName, DomainStatus, RelayName, RequestedResourceVersion};
use nervix_primitives::{
    sync::{Arc, broadcast::error::RecvError, watch},
    time::{MissedTickBehavior, interval},
};
use tracing::{debug, warn};

use super::{SessionShared, SessionTransport};
use crate::{
    application::{observation::dataflow_metric_target, session_service::SessionServiceImpl},
    registry::RegistryView,
    runtime::RuntimeEvent,
};

/// Sends a session its unsolicited events until the session ends.
pub(super) async fn run_session_events(
    shared: Arc<SessionShared>,
    mut write_ready: watch::Receiver<()>,
) {
    let service = shared.service.clone();
    let mut notices = service.inner.events.subscribe();
    let mut runtime_events = service.inner.runtime.subscribe_events();
    let mut domains = service.inner.consensus.subscribe_domains();
    let mut syncs = service.inner.domain_syncs.subscribe();
    let mut selection = shared.selection.subscribe();
    let mut leadership = service.inner.leadership.follow();
    let native = shared.transport == SessionTransport::Grpc;
    let mut told = ToldLeadership::new(shared.transport);
    let mut snapshots = nervix_primitives::declare_timer!(
        measurement,
        "Periodic statistics snapshot of the selected domain; also the console feed's liveness",
        interval(service.inner.operational.session.snapshot_interval())
    );
    snapshots.set_missed_tick_behavior(MissedTickBehavior::Delay);

    // The node publishes its leadership once its owner has read both inputs, normally before the
    // first session opens; a session that opens earlier waits here for that first value.
    let first = nervix_primitives::select! {
        biased;
        _ = shared.ended() => return,
        first = leadership.next() => first,
    };
    let first =
        first.assured("the session's service holds the leadership publication while it runs");
    if !shared.announce_leadership(&mut told, first).await {
        return;
    }
    if !shared.send_domains().await {
        return;
    }

    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            _ = shared.ended() => return,
            ready = write_ready.changed(), if native => {
                if ready.is_err() || !shared.announce_write_readiness().await {
                    return;
                }
            }
            notice = notices.recv() => match notice {
                Ok(notice) => {
                    if !shared.send_notice(notice).await {
                        return;
                    }
                }
                // The session resumes from the newest notice. Saying how many it skipped is what
                // stops the gap from looking like quiet.
                Err(RecvError::Lagged(skipped)) => {
                    warn!(skipped, "a session fell behind the server notice bus");
                }
                Err(RecvError::Closed) => return,
            },
            event = runtime_events.recv() => match event {
                Ok(RuntimeEvent::Error(event)) => {
                    let notice = ServerNotice {
                        level: NoticeLevel::Error,
                        kind: NoticeKind::Runtime,
                        message: event.message,
                        error: event.error,
                    };
                    if !shared.send_notice(notice).await {
                        return;
                    }
                }
                // As above: the runtime errors the session missed are gone, so the count is the
                // only record that they happened.
                Err(RecvError::Lagged(skipped)) => {
                    warn!(skipped, "a session fell behind the runtime event bus");
                }
                Err(RecvError::Closed) => return,
            },
            observed = leadership.next() => {
                let observed = observed
                    .assured("the session's service holds the leadership publication while it runs");
                if !shared.announce_leadership(&mut told, observed).await {
                    return;
                }
            }
            changed = domains.changed() => {
                if changed.is_err() {
                    return;
                }
                if !shared.send_domains().await {
                    return;
                }
                shared.forget_vanished_selection().await;
            }
            // The list names every operation a domain waits for, and a running sync is committed
            // nowhere, so no change of the domains announces it.
            changed = syncs.changed() => {
                if changed.is_err() {
                    return;
                }
                if !shared.send_domains().await {
                    return;
                }
            }
            changed = selection.changed() => {
                if changed.is_err() {
                    return;
                }
                snapshots.reset();
                if !shared.send_selected_domain().await {
                    return;
                }
            }
            _ = snapshots.tick() => {
                if !shared.send_selected_domain().await {
                    return;
                }
            }
        }
    }
}

impl SessionShared {
    /// Sends one event. `false` means the transport stopped taking frames.
    async fn send_event(&self, frame: EncodedFrame<ServerFrame>) -> bool {
        let sent = self.send_frame(frame).await;
        if sent.is_err() {
            debug!("the session's client left before an event reached it");
            return false;
        }
        true
    }

    async fn send_notice(&self, notice: ServerNotice) -> bool {
        match notice.encode(self.limits()) {
            Ok(frame) => self.send_event(frame).await,
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "a server notice does not fit a session frame");
                true
            }
        }
    }

    async fn announce_write_readiness(&self) -> bool {
        match LeaderWriteReady.encode(self.limits()) {
            Ok(frame) => self.send_event(frame).await,
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "a write readiness notice does not fit a session frame");
                true
            }
        }
    }

    /// Takes the step the leadership this node observed now takes for the session: tells it, tells
    /// it nothing, or ends a console session with a redirect. `false` means the session ended.
    async fn announce_leadership(&self, told: &mut ToldLeadership, observed: Leadership) -> bool {
        match told.step(observed) {
            LeadershipStep::Tell(leadership) => {
                let observed = LeadershipObserved { leadership };
                match observed.encode(self.limits()) {
                    Ok(frame) => self.send_event(frame).await,
                    Err(error) => {
                        warn!(error = %format_args!("{error:#}"), "a leadership observation does not fit a session frame");
                        true
                    }
                }
            }
            LeadershipStep::Nothing => true,
            LeadershipStep::Redirect(redirect) => {
                self.end(SessionEndReason::LeaderRedirect(redirect));
                false
            }
        }
    }

    async fn send_domains(&self) -> bool {
        let observed = DomainsObserved {
            domains: self.service.domain_infos().await,
        };
        match observed.encode(self.limits()) {
            Ok(frame) => self.send_event(frame).await,
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "the domain list does not fit a session frame");
                true
            }
        }
    }

    /// Stops observing a selected domain that no longer exists.
    async fn forget_vanished_selection(&self) {
        let selected = self.selection.borrow().clone();
        let Some(domain) = selected else {
            return;
        };
        let existing = self.service.inner.consensus.current_domain(&domain).await;
        if existing.is_none() {
            self.selection.send_replace(None);
        }
    }

    /// Sends the cluster summary and the snapshot of the selected domain, when one is selected.
    async fn send_selected_domain(&self) -> bool {
        let selected = self.selection.borrow().clone();
        let Some(domain) = selected else {
            return true;
        };
        // A node that has not installed an admitted revision yet has no graph to summarize or
        // show, and sends neither until a later tick finds one.
        let Some(view) = self.service.inner.runtime_admission.registry_view() else {
            return true;
        };
        let summary = self.service.cluster_observation(&view).await;
        match summary.encode(self.limits()) {
            Ok(frame) => {
                if !self.send_event(frame).await {
                    return false;
                }
            }
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "a cluster summary does not fit a session frame")
            }
        }
        let snapshot = self
            .service
            .domain_snapshot(&view, &domain, *self.limits())
            .await;
        match snapshot {
            Some(frame) => self.send_event(frame).await,
            None => true,
        }
    }
}

/// The leadership a session was told last, which decides the step each leadership its node
/// observes takes for it.
struct ToldLeadership {
    transport: SessionTransport,
    last: Option<Leadership>,
}

/// What one leadership the serving node observed does to a session.
#[derive(Debug, PartialEq, Eq)]
enum LeadershipStep {
    /// The session is told this leadership.
    Tell(Leadership),
    /// The session is told nothing: it was told this leadership last.
    Nothing,
    /// The console session ends with this redirect.
    Redirect(WireLeaderRedirect),
}

impl ToldLeadership {
    fn new(transport: SessionTransport) -> Self {
        Self {
            transport,
            last: None,
        }
    }

    /// The step `observed` takes. The publication gives native sessions every distinct tenure
    /// and endpoint observation. Two tenures may carry the same leader and endpoints.
    ///
    /// A console session is served only by the leader, so it is redirected once its node can name
    /// the console of another node that leads. Until then it stays open, whether it was served
    /// before or opened without a leader, and is told what its node knows: that no leader is known,
    /// or that the leader's console is not. An election therefore ends it with one redirect,
    /// straight to the node that won, or tells it that its own node leads again.
    fn step(&mut self, observed: Leadership) -> LeadershipStep {
        if let SessionTransport::Grpc = self.transport {
            return LeadershipStep::Tell(observed);
        }
        if let Leadership::Remote(leader) = &observed
            && leader.web_console_uri.is_some()
        {
            return LeadershipStep::Redirect(WireLeaderRedirect {
                leader: Some(leader.clone()),
            });
        }
        if self.last.as_ref() == Some(&observed) {
            return LeadershipStep::Nothing;
        }
        self.last = Some(observed.clone());
        LeadershipStep::Tell(observed)
    }
}

impl SessionServiceImpl {
    /// Every domain as this node's replica of the cluster state describes it, with the syncs this
    /// node runs on it.
    pub(in crate::application) async fn domain_infos(&self) -> Vec<DomainInfo> {
        let domains = self.inner.consensus.current_domains().await;
        let mut syncs: BTreeMap<DomainName, Vec<WaitingOperation>> = BTreeMap::new();
        for operation in self.inner.domain_syncs.operations().into_values() {
            let of_domain = syncs.entry(operation.domain.clone()).or_default();
            of_domain.push(operation.into());
        }
        let mut infos = Vec::with_capacity(domains.len());
        for (domain, state) in domains {
            let mut waiting = Vec::new();
            for operation in state.waiting_operations() {
                waiting.push(operation.into());
            }
            if let Some(running) = syncs.remove(&domain) {
                waiting.extend(running);
            }
            infos.push(DomainInfo {
                waiting,
                domain,
                status: state.status,
                pace: state.config.pace,
                start_version: state.start_version,
            });
        }
        infos
    }

    async fn cluster_observation(&self, view: &RegistryView) -> ClusterObserved {
        let domains = self.inner.consensus.current_domains().await;
        let mut running_domains = 0_u64;
        for state in domains.values() {
            if state.status == DomainStatus::Running {
                running_domains = running_domains
                    .checked_add(1)
                    .assured("the count never exceeds the domains the map holds");
            }
        }
        let mut graph_nodes = 0_u64;
        let mut relays = 0_u64;
        for (_, graph) in view.active_graphs() {
            let counts = graph.dataflow_graph_counts();
            let nodes: u64 = counts.nodes.arch_into();
            let graph_relays: u64 = counts.relays.arch_into();
            graph_nodes = graph_nodes
                .checked_add(nodes)
                .assured("every counted graph node is held in memory, so the total fits in u64");
            relays = relays
                .checked_add(graph_relays)
                .assured("every counted relay is held in memory, so the total fits in u64");
        }
        ClusterObserved {
            running_domains,
            graph_nodes,
            relays,
        }
    }

    /// The encoded snapshot of one domain: its live graph with runtime statistics, and the entities
    /// it declares. The graph is serialized and encoded inline while it is small and behind the
    /// control semaphore above that. `None` when the domain has gone, or the snapshot cannot be
    /// prepared or does not fit a frame.
    async fn domain_snapshot(
        &self,
        view: &RegistryView,
        domain: &DomainName,
        limits: SessionLimits,
    ) -> Option<EncodedFrame<ServerFrame>> {
        self.inner.consensus.current_domain(domain).await?;
        let graph = self.domain_graph(view, domain).await;
        let entities = self.domain_entities(view, domain).await;
        let executor = self.inner.runtime.executor();
        let chunk_bytes = executor.limits().bulk_chunk_bytes.as_u64();
        let reservation = match executor.reserve(MemoryClass::Commands, chunk_bytes).await {
            Ok(reservation) => reservation,
            Err(error) => {
                debug!(domain = domain.as_str(), error = %format_args!("{error:#}"), "a domain snapshot was skipped");
                return None;
            }
        };
        let snapshot_domain = domain.clone();
        let encoded = executor
            .run(
                CpuForm::BySize(CpuSemaphore::Control),
                reservation,
                move |_charge, _cancellation| {
                    encode_snapshot(&snapshot_domain, &graph, &entities, &limits)
                },
            )
            .await;
        match encoded {
            Ok(Ok(frame)) => Some(frame),
            Ok(Err(error)) => {
                warn!(
                    domain = domain.as_str(),
                    error = %format_args!("{error:#}"),
                    "a domain snapshot was not sent"
                );
                None
            }
            Err(error) => {
                debug!(domain = domain.as_str(), error = %format_args!("{error:#}"), "a domain snapshot was skipped");
                None
            }
        }
    }

    /// The live graph of one domain, with the runtime statistics and node health a snapshot
    /// shows. A domain without an active graph is an empty graph.
    async fn domain_graph(&self, view: &RegistryView, domain: &DomainName) -> DataflowGraph {
        let mut graph = match view.active_graph(domain) {
            Some(active) => active.to_dataflow_graph(domain.as_str()),
            None => DataflowGraph::new(domain.as_str()),
        };
        let runtime = &self.inner.runtime;
        graph.statistics = runtime.dataflow_domain_statistics(domain);
        for node in &mut graph.nodes {
            nervix_primitives::task::consume_budget().await;
            let Some((kind, identifier)) = dataflow_metric_target(&node.id) else {
                continue;
            };
            let health = self
                .dataflow_node_status_for_graph(domain, &kind, &identifier)
                .await;
            node.status = health.status;
            node.status_detail = health.detail;
            node.reconnect_wait_millis = health.reconnect_wait_millis;
            if kind != "RELAY" {
                continue;
            }
            let relay = RelayName::from(&identifier);
            node.statistics = runtime.dataflow_relay_buffer_statistics(domain, &relay);
            let mut listed = std::collections::BTreeSet::new();
            for branch in &node.branches {
                listed.insert(branch.branch.clone());
            }
            for branch in runtime.dataflow_relay_branch_statistics(domain, &relay) {
                if !listed.contains(&branch.branch) {
                    node.branches.push(branch);
                }
            }
        }
        for edge in &mut graph.edges {
            let Some(metric) = edge.metric.as_ref() else {
                continue;
            };
            edge.statistics = runtime.dataflow_edge_statistics(domain, metric);
            edge.branches = runtime.dataflow_edge_branch_statistics(domain, metric);
        }
        graph
    }

    /// The models and resources one domain declares, models first.
    async fn domain_entities(&self, view: &RegistryView, domain: &DomainName) -> Vec<DomainEntity> {
        let mut entities = Vec::new();
        for node in view.active_domain_entities(domain) {
            entities.push(DomainEntity::Model(node));
        }
        let resources = self.inner.consensus.current_resources().await;
        for name in resources.resources_in(domain) {
            let latest = resources.uploads.resolve_completed_version(
                domain,
                name,
                RequestedResourceVersion::Latest,
            );
            let latest_version = match latest {
                Ok(id) => Some(
                    NonZeroU64::new(id.version)
                        .assured("a resource catalog assigns versions counting from 1"),
                ),
                Err(_) => None,
            };
            entities.push(DomainEntity::Resource {
                name: name.clone(),
                latest_version,
            });
        }
        entities
    }
}

/// Serializes a domain graph and encodes the snapshot frame that carries it.
fn encode_snapshot(
    domain: &DomainName,
    graph: &DataflowGraph,
    entities: &[DomainEntity],
    limits: &SessionLimits,
) -> error_stack::Result<EncodedFrame<ServerFrame>, SnapshotEncodingError> {
    let graph_bytes = graph
        .serialize()
        .change_context(SnapshotEncodingError::Graph)?;
    let graph_json = String::from_utf8(graph_bytes).assured("a JSON serializer writes UTF-8 text");
    DomainSnapshotObserved::encode(domain, &graph_json, entities, limits)
        .change_context(SnapshotEncodingError::Frame)
}

/// Why a domain snapshot could not be encoded. The serializer's or the frame encoder's report is
/// beneath.
#[derive(Debug, thiserror::Error)]
enum SnapshotEncodingError {
    #[error("the domain graph could not be serialized")]
    Graph,
    #[error("the snapshot does not fit a session frame")]
    Frame,
}

#[cfg(test)]
mod tests;
