//! Who is in the cluster, and how to reach them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Gossip membership, current application-health observations, and the adapter that
//!   carries Chitchat exchanges on the interconnect management pool.
//! - **Depends on.** `chitchat`, authenticated HTTP/2 interconnect requests, the vocabulary's node
//!   names, and the gossip view types consensus reconciles membership from.
//! - **Must not know.** Domains, graphs, schedules or the runtime. Cluster topology and current
//!   application health are the whole answers it gives.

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
    collections::{BTreeMap, BTreeSet},
    io,
    net::{Ipv6Addr, SocketAddr, SocketAddrV6},
    num::{NonZeroU64, NonZeroUsize},
    time::{Duration, UNIX_EPOCH},
};

use arch_into::ArchInto as _;
use async_trait::async_trait;
use chitchat::{
    Chitchat, ChitchatHandle, ChitchatId, ChitchatMessage, Deserializable as _, NodeState,
    Serializable as _,
    transport::{Socket as GossipSocket, Transport as GossipTransport},
};
use error_stack::{Report, ResultExt as _};
use futures_util::future::join_all;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{GossipNode, GossipState};
use nervix_dns::DnsLookupError;
use nervix_interconnect::{
    BootstrapExpectation, InterconnectRequest, MAX_CLUSTER_ID_BYTES, PeerTarget, PoolClass,
    ProbeEvidence, ProbeFinding, ProbeHistory, ProbeStanding, RequestContext, RequestError,
    RequestSubquota, RunProbes, Transport as InterconnectTransport, TransportError,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, MAX_NAME_LEN, NodeEndpoint,
    NodePrerequisites, NodeServiceUrl,
};
use nervix_primitives::{
    collections::DashMap,
    publication::{ArcSwap, Guard},
    sync::{CancellationToken, StdArc, blocking::Mutex, broadcast, mpsc, watch},
    task::JoinHandle,
    time::Instant,
};
use nervix_recovery::{Discarded as _, Reported as _};
use rkyv::{Archive, Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, info, warn};

#[cfg(test)]
use crate::runtime::AdvertisedSubscriptionInterest;
use crate::runtime::SubscriptionInterestIndex;

mod licensing;
mod live_runs;
mod membership;
mod parameters;
mod peer_health_watcher;
mod prerequisites;
#[cfg(feature = "testing")]
pub(crate) use prerequisites::AdmissionGossipObservation;
mod run_probes;
mod settings;
mod subscriber_runs;
use live_runs::LiveRuns;
pub(crate) use live_runs::LiveRunsWatch;
use membership::LiveMembers;
pub(crate) use membership::MembershipChange;
use peer_health_watcher::PeerHealthStateWatcher;
pub use prerequisites::{
    ClockProbeError, ClockSkew, PrerequisitesView, register_clock_probe_handler,
};
use run_probes::PresentRunsWatcher;
pub(crate) use run_probes::{RunEvidence, RunProbesWatch};
pub use settings::{
    ClockSkewTolerance, GossipInterval, GossipReceiveQueueCapacity, GossipTombstoneGracePeriod,
    MembershipSettings, MembershipSettingsError, MembershipValues, NodeUnavailabilityTimeout,
};
use subscriber_runs::RunPresence;

const KEY_CLUSTER_ID: &str = "cluster_id";
const KEY_NODE_ID: &str = "node_id";
const KEY_GRPC_LISTEN_ADDR: &str = "grpc_listen_addr";
const KEY_GRPC_ADVERTISE_ADDR: &str = "grpc_advertise_addr";
const KEY_WEB_CONSOLE_ADVERTISE_ADDR: &str = "web_console_advertise_addr";
const KEY_INTERCONNECT_LISTEN_ADDR: &str = "interconnect_listen_addr";
const KEY_INTERCONNECT_ADVERTISE_ADDR: &str = "interconnect_advertise_addr";
const KEY_BOOTSTRAP_HOST: &str = "bootstrap_host";
const KEY_CLUSTER_PARAMETERS: &str = "cluster_parameters";
const KEY_TERMINATING: &str = "terminating";
const KEY_SUBSCRIPTION_INTEREST_PREFIX: &str = "subscription_interest:";
/// A slow destination can retain only this many unsent datagrams behind its one exchange worker.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Cluster Interconnect chapter gives each gossip destination a four-message \
                  queue that drops its newest datagram when full, for the next gossip round to \
                  retry"
    )
)]
const GOSSIP_OUTGOING_QUEUE_CAPACITY: usize = 4;
/// Chitchat's budget for one message: it builds every SynAck and Ack so that the message type, the
/// sender's digest and the state delta take at most one IPv4 UDP datagram's payload together,
/// whatever transport carries them, and splits larger state over later gossip rounds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Chitchat budgets every SynAck and Ack it builds to \
                  MAX_UDP_DATAGRAM_PAYLOAD_SIZE, the largest IPv4 UDP payload: 65,535 bytes less \
                  the 20-byte IPv4 and 8-byte UDP headers"
    )
)]
const CHITCHAT_MESSAGE_BUDGET_BYTES: usize = 65_507;
/// The header Chitchat writes before every message's type, outside its message budget.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Chitchat's message format opens with a two-byte magic number and a one-byte \
                  protocol version, which its message budget does not count"
    )
)]
const CHITCHAT_MESSAGE_HEADER_BYTES: usize = 3;
/// The largest message Chitchat builds, a whole budget behind its header, and so the largest
/// payload of a gossip exchange both peers accept. The management event is sized to carry this
/// payload with the exchange's typed request fields and envelope, and startup refuses a node whose
/// management-event bound cannot: [`GossipExchange::check_fits`].
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Cluster Interconnect chapter bounds a gossip message by the largest message \
                  Chitchat builds: its message budget and the header it writes outside that budget"
    )
)]
const MAX_GOSSIP_MESSAGE_BYTES: usize =
    CHITCHAT_MESSAGE_BUDGET_BYTES + CHITCHAT_MESSAGE_HEADER_BYTES;

/// The most members a cluster may have: how many nodes one gossip digest describes when each of
/// their names is as long as a name may be and each of their gossip addresses is an IPv6 one, the
/// largest entry. With more members, a digest would leave live ones out, and their peers would hear
/// of them in some messages only.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Cluster Interconnect chapter bounds a cluster by how many nodes with the \
                  longest name and an IPv6 gossip address one gossip digest describes"
    )
)]
pub const LARGEST_MEMBERSHIP: usize = chitchat::max_digest_entries(MAX_NAME_LEN, true);

/// The most members a cluster may have, which a scenario lowers to reach it with a few nodes.
pub(crate) fn largest_membership(faults: &crate::ConfiguredFaultInjection) -> usize {
    faults.lowered_membership().unwrap_or(LARGEST_MEMBERSHIP)
}

// A Syn carries the cluster identifier, with its length, in the room its digest leaves for the
// delta of an answer, so the longest identifier takes nothing from the digest.
const _: () = assert!(
    size_of::<u16>() + MAX_CLUSTER_ID_BYTES <= chitchat::DELTA_RESERVE_LEN,
    "a gossip Syn's cluster identifier must fit beside the largest digest"
);

/// Chitchat and its state lock belong to the same unmodeled gossip service.
type ChitchatState = nervix_primitives::unmodeled::sync::Mutex<Chitchat>;

#[cfg_attr(
    nervix_lint,
    nervix::value(cluster_access, reason = "gossip membership and cluster observations")
)]
pub struct ClusterHandle {
    local_run: ClusterNodeIdentity,
    chitchat: StdArc<ChitchatState>,
    /// The membership task owns the other reference and replaces this snapshot whenever the
    /// Chitchat live-node state watcher changes, or the runs this node's own probes find present.
    subscription_interest: StdArc<SubscriptionInterestPublication>,
    prerequisites: PrerequisitesView,
    /// The transport the gossip server and the membership task also hold, kept here so shutdown
    /// can close it before it asks the gossip server to stop.
    gossip_transport: InterconnectGossipTransport,
    chitchat_server: Mutex<Option<ChitchatHandle>>,
    gossip_shutdown: CancellationToken,
    events: ClusterEvents,
    peer_health_state: watch::Sender<PeerHealthStateSnapshot>,
    /// What this node's probes found of every member's recorded run.
    run_probes: watch::Sender<RunProbes>,
    /// The interval this node judges its probes by, shared with every run-probes watch taken.
    node_unavailability_timeout: StdArc<nervix_primitives::publication::ArcSwap<Duration>>,
    membership_task: Mutex<Option<JoinHandle<()>>>,
}

/// When a process incarnation advertised that it is terminating.
#[derive(Debug, Clone, Copy)]
pub struct TerminatingAdvertisement {
    advertised_at: Instant,
}

impl TerminatingAdvertisement {
    /// How much of `propagation` is still to pass since the advertisement, or `None` once it has
    /// passed.
    fn propagation_remaining(&self, propagation: Duration) -> Option<Duration> {
        let heard_by = self.advertised_at.checked_add(propagation)?;
        let remaining = heard_by.checked_duration_since(Instant::now())?;
        if remaining.is_zero() {
            return None;
        }
        Some(remaining)
    }
}

fn subscription_interests_of<'a>(
    nodes: impl IntoIterator<Item = (&'a ChitchatId, &'a NodeState)>,
) -> SubscriptionInterestIndex {
    let mut index = SubscriptionInterestIndex::default();
    for (chitchat_id, state) in nodes {
        let Some(identity) = cluster_node_identity(chitchat_id) else {
            continue;
        };
        for (key, _) in state.key_values() {
            let Some((domain, relay)) = subscription_interest_from_key(key) else {
                continue;
            };
            let version = state
                .get_versioned(key)
                .assured("key_values yields a live entry from this same immutable node state")
                .version;
            index.record(domain, relay, &identity, version);
        }
    }
    index
}

/// Atomic publication plus a cold-path change notification for creation handshakes.
struct SubscriptionInterestPublication {
    index: ArcSwap<SubscriptionInterestIndex>,
    /// The same membership writer publishes current process identities for ACK watcher lifetimes.
    live_runs: ArcSwap<LiveRuns>,
    changed: watch::Sender<()>,
}

impl SubscriptionInterestPublication {
    fn new() -> Self {
        Self {
            index: ArcSwap::from_pointee(SubscriptionInterestIndex::default()),
            live_runs: ArcSwap::from_pointee(LiveRuns::default()),
            changed: watch::channel(()).0,
        }
    }

    /// Publishes the interests of `heard`, the nodes gossip calls live, and of `unheard`, the runs
    /// gossip lost that this node's own probes still find present. Leaving those out would make a
    /// relay owner skip the subscribers of a node that is only silent for a moment. The process
    /// identities stay those gossip calls live.
    ///
    /// Both arrive in one index, so no reader sees a run missing while it moves from one to the
    /// other. A publication that lists what the last one did announces nothing.
    fn publish(
        &self,
        heard: &BTreeMap<ChitchatId, NodeState>,
        unheard: &BTreeMap<ChitchatId, NodeState>,
    ) {
        let index = subscription_interests_of(heard.iter().chain(unheard));
        let runs = membership::live_incarnations(heard);
        if index == **self.index.load() && self.live_runs.load().names(&runs) {
            return;
        }
        self.install(index, runs);
    }

    /// Puts `index` and `runs` in place, then announces them, so a waiter that marks the
    /// announcements it saw before it reads the index misses none.
    ///
    /// The membership task alone publishes, so no other publication comes between the runs this
    /// reads and the ones it puts in their place.
    fn install(
        &self,
        index: SubscriptionInterestIndex,
        runs: BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) {
        self.index.store(StdArc::new(index));
        let runs = self.live_runs.load().replaced_by(runs);
        self.live_runs.store(StdArc::new(runs));
        self.changed.send_replace(());
    }

    fn load(&self) -> Guard<StdArc<SubscriptionInterestIndex>> {
        self.index.load()
    }

    /// The run of `node` that the last publication calls live.
    fn live_run(&self, node: &ClusterNodeName) -> Option<ClusterNodeIncarnation> {
        self.live_runs.load().run_of(node)
    }

    async fn wait_for(
        &self,
        subscriber: &ClusterNodeIdentity,
        domain: &str,
        relay: &str,
        minimum_version: u64,
    ) {
        let mut changes = self.changed.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if self
                .load()
                .contains(subscriber, domain, relay, minimum_version)
            {
                return;
            }
            changes.changed().await.assured(
                "the subscription-interest publication retains its change sender for the server \
                 lifetime",
            );
        }
    }
}

/// What a relay owner keeps of the subscription interest publication, from the moment it attaches
/// to its cluster: the published index and a receiver of its announcements.
#[derive(Clone)]
pub(crate) struct SubscriptionInterestWatch {
    publication: StdArc<SubscriptionInterestPublication>,
    changes: watch::Receiver<()>,
}

impl SubscriptionInterestWatch {
    /// Resolves once the published index no longer lists `subscriber` for `relay` of `domain`, as
    /// when that node's last subscription to the relay ended. A node that advertises a newer
    /// interest in the relay is still listed.
    pub(crate) async fn until_withdrawn(
        &self,
        subscriber: &ClusterNodeName,
        domain: &str,
        relay: &str,
    ) {
        let mut changes = self.changes.clone();
        loop {
            nervix_primitives::task::consume_budget().await;
            // The publication announces an index once it is in place, so the announcements seen
            // are marked before the index is read: a publication after the read wakes the wait.
            changes.mark_unchanged();
            let listed = {
                let index = self.publication.load();
                match index.nodes(domain, relay) {
                    Some(nodes) => nodes.contains_key(subscriber),
                    None => false,
                }
            };
            if !listed {
                return;
            }
            changes.changed().await.assured(
                "this watch holds the subscription-interest publication, and with it the change \
                 sender, for as long as it lives",
            );
        }
    }
}

/// The gossip event bus, and the one way a change of this node's live set reaches a session
/// attached to it.
///
/// Offering goes through [`Self::offer`] rather than through the sender directly. The membership
/// task records each change in its own `info` line first, with the node and its incarnation as
/// fields, and that line is the record: it is written whether or not anyone is attached.
/// The bus's one subscriber is the relay that republishes each change as exactly one `Membership`
/// session notice. An offer made before that relay subscribes, or after it stopped, finds no
/// receiver, which costs the operator nothing.
#[derive(Clone)]
struct ClusterEvents {
    sender: broadcast::Sender<MembershipChange>,
}

impl ClusterEvents {
    /// How many changes its relay has not taken yet the bus of a node whose session notices keep
    /// `session_notice_capacity` notices keeps before it drops the oldest. Its one subscriber, the
    /// relay, republishes each change as exactly one session notice, so the bus keeps that
    /// backlog: the notices it feeds keep no more than that either.
    fn capacity_for(session_notice_capacity: NonZeroU64) -> usize {
        usize::try_from(session_notice_capacity.get()).assured(
            "session-notice-capacity's definition bounds it by the portable channel capacity",
        )
    }

    fn for_session_notices(session_notice_capacity: NonZeroU64) -> Self {
        let (sender, _) = broadcast::channel(Self::capacity_for(session_notice_capacity));
        Self { sender }
    }

    /// Offer an already-recorded change of this node's live set to attached sessions.
    fn offer(&self, change: MembershipChange) {
        self.sender
            .send(change)
            .discarded("the membership task logged this change before offering it to sessions");
    }

    fn subscribe(&self) -> broadcast::Receiver<MembershipChange> {
        self.sender.subscribe()
    }
}

/// One exact advertised endpoint whose application health this node should observe.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PeerHealthEndpoint {
    identity: ClusterNodeIdentity,
    endpoint: NodeEndpoint,
}

impl PeerHealthEndpoint {
    pub(crate) fn new(identity: ClusterNodeIdentity, endpoint: NodeEndpoint) -> Self {
        Self { identity, endpoint }
    }
}

/// The retained identity of one probe attempt.
///
/// The generated endpoint generation prevents a late result from an endpoint that disappeared and
/// later returned with the same advertised address from becoming current again.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PeerHealthProbeTarget {
    identity: ClusterNodeIdentity,
    endpoint_generation: u64,
    endpoint: NodeEndpoint,
}

impl PeerHealthProbeTarget {
    pub(crate) fn identity(&self) -> &ClusterNodeIdentity {
        &self.identity
    }

    pub(crate) fn node_id(&self) -> &ClusterNodeName {
        self.identity.node_id()
    }

    pub(crate) const fn endpoint_generation(&self) -> u64 {
        self.endpoint_generation
    }

    pub(crate) const fn endpoint(&self) -> &NodeEndpoint {
        &self.endpoint
    }

    fn matches_endpoint(&self, endpoint: &PeerHealthEndpoint) -> bool {
        self.identity == endpoint.identity && self.endpoint == endpoint.endpoint
    }

    fn matches_gossip_node(&self, node: &GossipNode) -> bool {
        self.identity == node.identity()
            && node.interconnect_endpoint.as_ref() == Some(&self.endpoint)
    }
}

/// The semantic outcome of one attempted application-health observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PeerHealthProbeOutcome {
    Healthy(ClusterNodeIdentity),
    Failure,
    CapacityExhausted,
}

/// One completed probe, timestamped on this observing node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PeerHealthProbeResult {
    target: PeerHealthProbeTarget,
    outcome: PeerHealthProbeOutcome,
    observed_at: Instant,
}

impl PeerHealthProbeResult {
    pub(crate) fn new(
        target: PeerHealthProbeTarget,
        outcome: PeerHealthProbeOutcome,
        observed_at: Instant,
    ) -> Self {
        Self {
            target,
            outcome,
            observed_at,
        }
    }

    /// The result of one probe of `target` that ended at `observed_at`, answered by the run it
    /// names or failed.
    pub(crate) fn of_probe(
        target: PeerHealthProbeTarget,
        answered: Result<ClusterNodeIdentity, Report<RequestError>>,
        observed_at: Instant,
    ) -> Self {
        let outcome = match answered {
            Ok(identity) if &identity == target.identity() => {
                PeerHealthProbeOutcome::Healthy(identity)
            }
            Ok(identity) => {
                debug!(
                    ?target,
                    ?identity,
                    "application health probe returned a different identity"
                );
                PeerHealthProbeOutcome::Failure
            }
            Err(error) if error.current_context().is_capacity_exhaustion() => {
                PeerHealthProbeOutcome::CapacityExhausted
            }
            Err(error) => {
                debug!(
                    ?target,
                    error = %format_args!("{error:#}"),
                    "application health probe failed"
                );
                PeerHealthProbeOutcome::Failure
            }
        };
        Self::new(target, outcome, observed_at)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerHealthResultDisposition {
    Published { revision: u64 },
    Superseded,
}

#[derive(Debug, Clone)]
pub(crate) struct PeerHealthSnapshot {
    #[cfg(test)]
    revision: u64,
    #[cfg(test)]
    availability_revision: u64,
    statuses: BTreeMap<ClusterNodeName, ProbeStanding>,
    targets: BTreeMap<ClusterNodeName, PeerHealthProbeTarget>,
    latest_outcomes: BTreeMap<ClusterNodeName, PeerHealthObservationKind>,
    observation_times: BTreeMap<ClusterNodeName, Instant>,
}

impl PeerHealthSnapshot {
    #[cfg(test)]
    pub(crate) const fn revision(&self) -> u64 {
        self.revision
    }

    #[cfg(test)]
    pub(crate) const fn availability_revision(&self) -> u64 {
        self.availability_revision
    }

    pub(crate) fn status(&self, node_id: &ClusterNodeName) -> Option<ProbeStanding> {
        self.statuses.get(node_id).copied()
    }

    pub(crate) fn latest_outcome(
        &self,
        node_id: &ClusterNodeName,
    ) -> Option<PeerHealthObservationKind> {
        self.latest_outcomes.get(node_id).copied()
    }

    pub(crate) fn observed_at(&self, node_id: &ClusterNodeName) -> Option<Instant> {
        self.observation_times.get(node_id).copied()
    }

    pub(crate) fn unavailable_nodes(&self) -> BTreeSet<ClusterNodeName> {
        self.statuses
            .iter()
            .filter_map(|(node_id, status)| {
                if *status == ProbeStanding::Unavailable {
                    Some(node_id.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    /// The runs application health observed within the node-unavailability interval and that have
    /// not failed for all of it.
    fn recently_observed_runs(&self) -> BTreeSet<ClusterNodeIdentity> {
        let mut runs = BTreeSet::new();
        for (node_id, target) in &self.targets {
            if self
                .status(node_id)
                .is_some_and(ProbeStanding::has_recent_evidence)
            {
                runs.insert(target.identity.clone());
            }
        }
        runs
    }

    /// A previously discovered incarnation keeps its established health target while Chitchat
    /// briefly stops calling it live, for as long as application health observed it within the
    /// node-unavailability interval. A replacement incarnation or endpoint needs fresh discovery.
    pub(crate) fn retains_known_node(&self, node: &GossipNode) -> bool {
        let Some(status) = self.status(&node.node_id) else {
            return false;
        };
        status.has_recent_evidence()
            && self
                .targets
                .get(&node.node_id)
                .is_some_and(|target| target.matches_gossip_node(node))
    }

    fn retain_known_nodes(
        &self,
        availability: &mut GossipState,
        known_nodes: &BTreeMap<ClusterNodeName, GossipNode>,
    ) {
        let live_node_ids = availability
            .live_nodes
            .iter()
            .map(|node| node.node_id.clone())
            .collect::<BTreeSet<_>>();
        for (node_id, node) in known_nodes {
            if !live_node_ids.contains(node_id) && self.retains_known_node(node) {
                availability.live_nodes.push(node.clone());
                availability.dead_node_ids.remove(node_id);
            }
        }
        availability.dead_node_ids.extend(self.unavailable_nodes());
    }
}

/// The latest diagnostic outcome, retained even when its effective availability is unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerHealthObservationKind {
    Healthy,
    Failure,
    CapacityExhausted,
}

impl ProbeFinding for PeerHealthObservationKind {
    fn evidence(self) -> ProbeEvidence {
        match self {
            Self::Healthy => ProbeEvidence::Reached,
            Self::Failure => ProbeEvidence::Failed,
            Self::CapacityExhausted => ProbeEvidence::Undecided,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RetainedPeerHealth {
    target: PeerHealthProbeTarget,
    history: ProbeHistory<PeerHealthObservationKind>,
}

#[derive(Debug, Clone, Default)]
struct PeerHealthStateSnapshot {
    revision: u64,
    availability_revision: u64,
    next_endpoint_generation: u64,
    peers: BTreeMap<ClusterNodeName, RetainedPeerHealth>,
    effective_statuses: BTreeMap<ClusterNodeName, ProbeStanding>,
}

impl PeerHealthStateSnapshot {
    const fn revision(&self) -> u64 {
        self.revision
    }

    const fn availability_revision(&self) -> u64 {
        self.availability_revision
    }

    fn replace_endpoints(
        &mut self,
        endpoints: impl IntoIterator<Item = PeerHealthEndpoint>,
        observed_live_nodes: &BTreeSet<ClusterNodeName>,
        now: Instant,
        observation_freshness: Duration,
    ) -> Vec<PeerHealthProbeTarget> {
        let mut desired = BTreeMap::new();
        for endpoint in endpoints {
            let node_id = endpoint.identity.node_id().clone();
            match desired.entry(node_id) {
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    if endpoint > *entry.get() {
                        entry.insert(endpoint);
                    }
                }
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(endpoint);
                }
            }
        }

        let previous = std::mem::take(&mut self.peers);
        let mut next = BTreeMap::new();
        for (node_id, endpoint) in desired {
            let retained = match previous.get(&node_id) {
                Some(current) if current.target.matches_endpoint(&endpoint) => current.clone(),
                Some(_) | None => RetainedPeerHealth {
                    target: PeerHealthProbeTarget {
                        identity: endpoint.identity,
                        endpoint_generation: self.issue_endpoint_generation(),
                        endpoint: endpoint.endpoint,
                    },
                    history: ProbeHistory::default(),
                },
            };
            next.insert(node_id, retained);
        }
        let changed = previous != next;
        self.peers = next;
        if changed {
            let statuses = self.derive_effective_statuses(now, observation_freshness);
            // Discovery can stop probing a peer after both gossip and health exclude it. Its
            // retirement changes diagnostics, but every reader of availability already excluded
            // it.
            let availability_changed = self.peers.iter().any(|(node, peer)| {
                previous.get(node) != Some(peer)
                    || statuses.get(node) != self.effective_statuses.get(node)
            }) || previous.keys().any(|node| {
                !self.peers.contains_key(node)
                    && (observed_live_nodes.contains(node)
                        || self.effective_statuses.get(node) != Some(&ProbeStanding::Unavailable))
            });
            self.effective_statuses = statuses;
            self.advance_revision();
            if availability_changed {
                self.advance_availability_revision();
            }
        } else {
            self.refresh_effective_statuses(now, observation_freshness);
        }
        self.peers
            .values()
            .map(|peer| peer.target.clone())
            .collect()
    }

    fn record_result(
        &mut self,
        result: PeerHealthProbeResult,
        observation_freshness: Duration,
    ) -> PeerHealthResultDisposition {
        let node_id = result.target.node_id().clone();
        let Some(peer) = self.peers.get_mut(&node_id) else {
            return PeerHealthResultDisposition::Superseded;
        };
        if peer.target != result.target {
            return PeerHealthResultDisposition::Superseded;
        }
        let outcome = match result.outcome {
            PeerHealthProbeOutcome::Healthy(identity) => {
                if identity != peer.target.identity {
                    return PeerHealthResultDisposition::Superseded;
                }
                PeerHealthObservationKind::Healthy
            }
            PeerHealthProbeOutcome::Failure => PeerHealthObservationKind::Failure,
            PeerHealthProbeOutcome::CapacityExhausted => {
                PeerHealthObservationKind::CapacityExhausted
            }
        };
        if !peer
            .history
            .observe(outcome, result.observed_at, observation_freshness)
        {
            return PeerHealthResultDisposition::Superseded;
        }
        let effective_statuses =
            self.derive_effective_statuses(result.observed_at, observation_freshness);
        let availability_changed = effective_statuses != self.effective_statuses;
        self.effective_statuses = effective_statuses;
        self.advance_revision();
        if availability_changed {
            self.advance_availability_revision();
        }
        PeerHealthResultDisposition::Published {
            revision: self.revision,
        }
    }

    fn effective_snapshot(
        &mut self,
        now: Instant,
        observation_freshness: Duration,
    ) -> PeerHealthSnapshot {
        self.refresh_effective_statuses(now, observation_freshness);
        PeerHealthSnapshot {
            #[cfg(test)]
            revision: self.revision,
            #[cfg(test)]
            availability_revision: self.availability_revision,
            statuses: self.effective_statuses.clone(),
            targets: self
                .peers
                .iter()
                .map(|(node_id, peer)| (node_id.clone(), peer.target.clone()))
                .collect(),
            latest_outcomes: self
                .peers
                .iter()
                .filter_map(|(node_id, peer)| {
                    let outcome = peer.history.latest()?;
                    Some((node_id.clone(), outcome))
                })
                .collect(),
            observation_times: self
                .peers
                .iter()
                .filter_map(|(node_id, peer)| {
                    let observed_at = peer.history.observed_at()?;
                    Some((node_id.clone(), observed_at))
                })
                .collect(),
        }
    }

    fn refresh_effective_statuses(
        &mut self,
        now: Instant,
        observation_freshness: Duration,
    ) -> bool {
        let next = self.derive_effective_statuses(now, observation_freshness);
        if next == self.effective_statuses {
            return false;
        }
        self.effective_statuses = next;
        self.advance_revision();
        self.advance_availability_revision();
        true
    }

    fn derive_effective_statuses(
        &self,
        now: Instant,
        observation_freshness: Duration,
    ) -> BTreeMap<ClusterNodeName, ProbeStanding> {
        self.peers
            .iter()
            .map(|(node_id, peer)| {
                (
                    node_id.clone(),
                    peer.history.standing(now, observation_freshness),
                )
            })
            .collect()
    }

    fn next_effective_transition(
        &self,
        now: Instant,
        observation_freshness: Duration,
    ) -> Option<Instant> {
        self.peers
            .values()
            .filter_map(|peer| peer.history.next_transition(now, observation_freshness))
            .min()
    }

    fn issue_endpoint_generation(&mut self) -> u64 {
        self.next_endpoint_generation = self
            .next_endpoint_generation
            .checked_add(1)
            .assured("a process cannot publish u64::MAX endpoint generations during its lifetime");
        self.next_endpoint_generation
    }

    fn advance_revision(&mut self) {
        self.revision = self
            .revision
            .checked_add(1)
            .assured("a process cannot publish u64::MAX peer-health revisions during its lifetime");
    }

    fn advance_availability_revision(&mut self) {
        self.availability_revision = self.availability_revision.checked_add(1).assured(
            "a process cannot publish u64::MAX peer-health availability revisions during its \
             lifetime",
        );
    }
}

/// Retained inputs whose changes can alter the node's effective cluster view.
///
/// Application-health failure becomes effective after an elapsed monotonic deadline without a
/// retained-input change. The watcher owns that deadline so consumers can re-evaluate cluster state
/// without sampling it on an interval.
/// A subscription to the live set gossip publishes. It reports the changes made after it: a node
/// joining or leaving, and a change of a key a live node advertises, such as its endpoints.
pub(crate) struct LiveNodeWatcher {
    states: nervix_primitives::unmodeled::sync::watch::Receiver<BTreeMap<ChitchatId, NodeState>>,
}

impl LiveNodeWatcher {
    /// Coalesce updates already published before the next read of the live set.
    pub(crate) fn mark_seen(&mut self) {
        self.states.mark_unchanged();
    }

    /// Waits for the next change after the subscription or after the previous wait returned.
    /// `false` once gossip stopped publishing the live set.
    pub(crate) async fn changed(&mut self) -> bool {
        self.states.changed().await.is_ok()
    }
}

pub(crate) struct ClusterStateWatcher<'a> {
    live_node_states:
        nervix_primitives::unmodeled::sync::watch::Receiver<BTreeMap<ChitchatId, NodeState>>,
    peer_health_state: PeerHealthStateWatcher<'a>,
    present_runs: PresentRunsWatcher<'a>,
}

impl ClusterStateWatcher<'_> {
    pub(crate) fn wait_for_change_or_next_unavailability(
        &mut self,
    ) -> impl std::future::Future<Output = ()> + '_ {
        let Self {
            live_node_states,
            peer_health_state,
            present_runs,
        } = self;
        let peer_health_change = peer_health_state.wait_for_change_or_next_transition();
        let present_runs_change = present_runs.wait_for_change();
        async move {
            nervix_primitives::select! {
                changed = live_node_states.changed() => changed.assured(
                    "the cluster handle retains its Chitchat state sender for its lifetime",
                ),
                _ = peer_health_change => {}
                _ = present_runs_change => {}
            }
        }
    }
}

#[derive(Clone)]
pub struct ClusterSettings {
    #[cfg(feature = "turmoil")]
    pub gossip_seed: u64,
    pub cluster_id: String,
    #[cfg_attr(
        nervix_lint,
        nervix::identity(node, reason = "configured cluster member identity")
    )]
    pub node_id: ClusterNodeName,
    pub grpc_listen_addr: SocketAddr,
    pub client_advertise_url: NodeServiceUrl,
    pub console_advertise_url: NodeServiceUrl,
    pub interconnect_advertise_addr: NodeEndpoint,
    pub bootstrap_host: Option<String>,
    /// The interconnect endpoint the stored membership recorded for each other member, which a
    /// returning node dials before it has heard from anyone.
    pub recovered_members: BTreeMap<ClusterNodeName, NodeEndpoint>,
    pub interconnect: InterconnectTransport,
    pub membership: MembershipSettings,
    /// This node's resolved `session-notice-capacity`, the backlog its session notices keep, from
    /// which the membership event bus takes its capacity.
    pub session_notice_capacity: NonZeroU64,
    pub prerequisites: NodePrerequisites,
    pub fault_injection: crate::ConfiguredFaultInjection,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct GossipExchange {
    from: SocketAddr,
    payload: Vec<u8>,
}

/// Why a node refused one gossip exchange.
///
/// The refusal is the exchange's answer on the wire, so the sending node learns why its message was
/// not taken without parsing text.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the fixed gossip wire answer carries a typed exchange refusal"
    )
)]
enum GossipExchangeRefusal {
    #[error("a gossip message of {size} bytes exceeds the {limit}-byte bound")]
    Oversized { size: u64, limit: u64 },
    #[error("the answering node's gossip receiver has shut down")]
    ReceiverClosed,
}

/// Why this node cannot gossip: the management-event bound every member shares cannot carry the
/// largest exchange both peers accept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum GossipExchangeBoundError {
    #[error(
        "the largest gossip exchange, a {gossip_bytes}-byte payload with its typed request \
         fields, cannot travel as one management request within the {management_event_bytes}-byte \
         management-event bound"
    )]
    LargestExchange {
        gossip_bytes: u64,
        management_event_bytes: u64,
    },
}

impl GossipExchange {
    /// The largest exchange either peer accepts: a payload of the gossip bound, from an address of
    /// the widest form an exchange can name.
    fn largest() -> Self {
        Self {
            from: SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::UNSPECIFIED,
                u16::MAX,
                u32::MAX,
                u32::MAX,
            )),
            payload: vec![0; MAX_GOSSIP_MESSAGE_BYTES],
        }
    }

    /// Refuses a node whose management-event bound of `management_event_bytes` cannot carry the
    /// largest exchange as one typed request, its fields and envelope included, measured by
    /// `interconnect` as a send encodes it.
    fn check_fits(
        interconnect: &InterconnectTransport,
        management_event_bytes: u64,
    ) -> Result<(), Report<GossipExchangeBoundError>> {
        interconnect
            .check_request_fits(&Self::largest())
            .change_context(GossipExchangeBoundError::LargestExchange {
                gossip_bytes: MAX_GOSSIP_MESSAGE_BYTES.arch_into(),
                management_event_bytes,
            })
    }

    /// Refuses a message larger than one gossip exchange may carry.
    fn check_size(&self) -> Result<(), GossipExchangeRefusal> {
        if self.payload.len() > MAX_GOSSIP_MESSAGE_BYTES {
            return Err(GossipExchangeRefusal::Oversized {
                size: self.payload.len().arch_into(),
                limit: MAX_GOSSIP_MESSAGE_BYTES.arch_into(),
            });
        }
        Ok(())
    }
}

impl InterconnectRequest for GossipExchange {
    type Response = Result<(), GossipExchangeRefusal>;

    const NAME: &'static str = "gossip_exchange";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Discovery;
    const REQUIRES_LIVE_TARGET: bool = false;
}

#[derive(Clone)]
struct InterconnectGossipTransport {
    inner: StdArc<InterconnectGossipTransportInner>,
}

struct InterconnectGossipTransportInner {
    listen_addr: SocketAddr,
    advertise_addr: SocketAddr,
    interconnect: InterconnectTransport,
    fault_injection: crate::ConfiguredFaultInjection,
    routes: DashMap<SocketAddr, GossipRoute>,
    outgoing: DashMap<SocketAddr, nervix_primitives::unmodeled::sync::mpsc::Sender<Vec<u8>>>,
    incoming_tx: mpsc::Sender<GossipDatagram>,
    incoming_rx: Mutex<Option<mpsc::Receiver<GossipDatagram>>>,
    /// Cancelled by [`InterconnectGossipTransport::close`]; every exchange in flight or started
    /// afterwards fails at once.
    closed: CancellationToken,
}

struct GossipDatagram {
    from: SocketAddr,
    payload: Vec<u8>,
}

#[derive(Clone)]
struct GossipRoute {
    peer: GossipRoutePeer,
    target: PeerTarget,
}

/// Who answers at a gossip route's endpoint.
#[derive(Clone)]
enum GossipRoutePeer {
    /// The node this node authenticated there.
    Authenticated(ClusterNodeName),
    /// No node authenticated yet: the first exchange authenticates whoever answers, judged by what
    /// the endpoint is expected to serve.
    Expected(BootstrapExpectation),
}

/// One endpoint the stored membership recorded for a member, with what resolving it gave.
struct RecoveredRoute {
    member: ClusterNodeName,
    endpoint: NodeEndpoint,
    resolved: Result<Vec<PeerTarget>, Report<DnsLookupError>>,
}

/// Chitchat requires a standard error; keep the interconnect report inside that boundary.
#[derive(Debug, thiserror::Error)]
enum GossipExchangeFailure {
    #[error("{0}")]
    Transport(Report<TransportError>),
    #[error("{0}")]
    Request(Report<RequestError>),
}

impl InterconnectGossipTransport {
    /// Registers the exchange handler on `interconnect`, with a queue of `receive_queue_capacity`
    /// incoming datagrams between that handler and Chitchat.
    fn build(
        interconnect: InterconnectTransport,
        advertise_addr: SocketAddr,
        seed_routes: BTreeMap<SocketAddr, GossipRoute>,
        local_node_id: ClusterNodeName,
        fault_injection: crate::ConfiguredFaultInjection,
        receive_queue_capacity: NonZeroUsize,
    ) -> io::Result<Self> {
        let (incoming_tx, incoming_rx) = mpsc::channel(receive_queue_capacity.get());
        let routes = DashMap::new();
        for (addr, route) in seed_routes {
            routes.insert(addr, route);
        }
        let transport = Self {
            inner: StdArc::new(InterconnectGossipTransportInner {
                listen_addr: interconnect.local_addr(),
                advertise_addr,
                interconnect: interconnect.clone(),
                fault_injection: fault_injection.clone(),
                routes,
                outgoing: DashMap::new(),
                incoming_tx,
                incoming_rx: Mutex::new(Some(incoming_rx)),
                closed: CancellationToken::new(),
            }),
        };
        let handler_transport = transport.clone();
        #[cfg(not(feature = "testing"))]
        drop((local_node_id, fault_injection));
        interconnect
            .register_handler::<GossipExchange, _, _>(move |context, request| {
                let transport = handler_transport.clone();
                #[cfg(feature = "testing")]
                let local_node_id = local_node_id.clone();
                #[cfg(feature = "testing")]
                let fault_injection = fault_injection.clone();
                async move {
                    #[cfg(feature = "testing")]
                    fault_injection
                        .hold_blocked_gossip_exchange(context.peer_node_id(), &local_node_id)
                        .await;
                    transport.receive(context, request).await
                }
            })
            .map_err(|error| io::Error::other(error.to_string()))?;
        Ok(transport)
    }

    async fn receive(
        &self,
        context: RequestContext,
        request: GossipExchange,
    ) -> Result<(), GossipExchangeRefusal> {
        request.check_size()?;
        let target = PeerTarget::new(request.from, context.peer_advertised_host().to_string());
        self.inner
            .interconnect
            .register_outbound_target(context.peer_node_id().clone(), target.endpoint());
        self.inner
            .interconnect
            .note_announced_address(context.peer_node_id(), &target);
        self.inner.routes.insert(
            request.from,
            GossipRoute {
                peer: GossipRoutePeer::Authenticated(context.peer_node_id().clone()),
                target,
            },
        );
        self.inner
            .incoming_tx
            .send(GossipDatagram {
                from: request.from,
                payload: request.payload,
            })
            .await
            .map_err(|_| GossipExchangeRefusal::ReceiverClosed)
    }

    /// The newest run of every node `ids` name, this node apart. A node that restarted is live
    /// under its earlier run too until that run is declared dead, and only its newest run says
    /// where the node is reached now.
    fn newest_runs<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a ChitchatId>,
    ) -> BTreeMap<ClusterNodeName, &'a ChitchatId> {
        let mut newest = BTreeMap::<ClusterNodeName, &'a ChitchatId>::new();
        for id in ids {
            let Ok(node_id) = ClusterNodeName::parse(&id.node_id) else {
                continue;
            };
            if &node_id == self.inner.interconnect.node_id() {
                continue;
            }
            match newest.entry(node_id) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(id);
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    if id.generation_id > entry.get().generation_id {
                        entry.insert(id);
                    }
                }
            }
        }
        newest
    }

    /// Dials every live node at the endpoint its newest run advertises, and passes on the address
    /// gossip holds for that run. Registering an earlier run's endpoint too would move the node's
    /// target back and forth, retiring its connections each time.
    fn refresh_routes(&self, nodes: &BTreeMap<ChitchatId, NodeState>) {
        for (node_id, id) in self.newest_runs(nodes.keys()) {
            let Some(state) = nodes.get(id) else {
                continue;
            };
            let Some(endpoint) = advertised_endpoint(state) else {
                continue;
            };
            if endpoint.port() != id.gossip_advertise_addr.port() {
                continue;
            }
            let target = PeerTarget::new(id.gossip_advertise_addr, endpoint.host().to_string());
            let run = ClusterNodeIdentity::new(
                node_id.clone(),
                ClusterNodeIncarnation::new(id.generation_id),
            );
            self.inner
                .interconnect
                .register_outbound_target(node_id.clone(), endpoint);
            self.inner.interconnect.note_reported_address(&run, &target);
            self.inner.routes.insert(
                id.gossip_advertise_addr,
                GossipRoute {
                    peer: GossipRoutePeer::Authenticated(node_id),
                    target,
                },
            );
        }
    }

    /// Stops queued and in-flight gossip exchanges before the Chitchat server is asked to stop.
    fn close(&self) {
        self.inner.closed.cancel();
    }

    /// Enqueues one datagram without waiting for its destination's interconnect request.
    ///
    /// Every destination has its own bounded queue and worker. A stalled peer can fill only its
    /// own queue, while Chitchat continues receiving and sending to the other peers.
    fn enqueue(&self, to: SocketAddr, payload: Vec<u8>) -> anyhow::Result<()> {
        if self.inner.closed.is_cancelled() {
            anyhow::bail!("interconnect gossip transport is closed");
        }
        let sender = self
            .inner
            .outgoing
            .entry(to)
            .or_insert_with(|| {
                let (sender, receiver) = nervix_primitives::unmodeled::sync::mpsc::channel(
                    GOSSIP_OUTGOING_QUEUE_CAPACITY,
                );
                let transport = self.clone();
                nervix_primitives::unmodeled::task::spawn(async move {
                    transport.send_queued(to, receiver).await;
                });
                sender
            })
            .value()
            .clone();
        match sender.try_send(payload) {
            Ok(()) => Ok(()),
            Err(nervix_primitives::unmodeled::sync::mpsc::error::TrySendError::Full(_)) => {
                debug!(peer = %to, "dropped gossip datagram because the peer queue is full");
                Ok(())
            }
            Err(nervix_primitives::unmodeled::sync::mpsc::error::TrySendError::Closed(_)) => {
                anyhow::bail!("interconnect gossip peer queue is closed")
            }
        }
    }

    async fn send_queued(
        &self,
        to: SocketAddr,
        mut receiver: nervix_primitives::unmodeled::sync::mpsc::Receiver<Vec<u8>>,
    ) {
        loop {
            nervix_primitives::unmodeled::task::consume_budget().await;
            let payload = nervix_primitives::unmodeled::select! {
                _ = self.inner.closed.cancelled() => return,
                payload = receiver.recv() => match payload {
                    Some(payload) => payload,
                    None => return,
                },
            };
            let exchange = self.exchange(to, payload);
            match self.inner.closed.run_until_cancelled(exchange).await {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    debug!(peer = %to, %error, "gossip exchange failed");
                }
                None => return,
            }
        }
    }

    async fn exchange(&self, to: SocketAddr, payload: Vec<u8>) -> anyhow::Result<()> {
        let route = match self.inner.routes.get(&to) {
            Some(route) => route.clone(),
            None => GossipRoute {
                peer: GossipRoutePeer::Expected(BootstrapExpectation::AnyMember),
                target: PeerTarget::new(to, to.ip().to_string()),
            },
        };
        let node_id = match route.peer {
            GossipRoutePeer::Authenticated(node_id) => {
                // The application-health topology can retire a peer after Chitchat declares it
                // dead. Chitchat still probes that peer, including on a bootstrap node with no
                // configured seeds, so restore the authenticated route before trying the probe.
                // Only a missing target is restored. A node with a target keeps it, wherever the
                // route's endpoint is: the address an earlier run of a restarted node advertised
                // stays a route until Chitchat forgets that run, and the probe then reaches the
                // node's current run instead of moving the node back to the run that is gone.
                let restored = self
                    .inner
                    .interconnect
                    .restore_outbound_target(node_id.clone(), route.target.endpoint());
                debug!(
                    peer = %to,
                    node = %node_id,
                    endpoint = %restored,
                    "gossip probes a route through the endpoint its node is reached at"
                );
                node_id
            }
            GossipRoutePeer::Expected(expectation) => {
                let node_id = self
                    .inner
                    .interconnect
                    .bootstrap_target(route.target.clone(), expectation)
                    .await
                    .map_err(|error| anyhow::Error::new(GossipExchangeFailure::Transport(error)))?;
                self.inner.routes.insert(
                    to,
                    GossipRoute {
                        peer: GossipRoutePeer::Authenticated(node_id.clone()),
                        target: route.target,
                    },
                );
                node_id
            }
        };
        if let Some(delay) = self.inner.fault_injection.gossip_send_delay(&node_id) {
            nervix_primitives::declare_timer!(
                pacing,
                "Delays gossip delivery by the time supplied by the test",
                nervix_primitives::unmodeled::time::sleep(delay)
            )
            .await;
        }
        let response = self
            .inner
            .interconnect
            .request(
                &node_id,
                GossipExchange {
                    from: self.inner.advertise_addr,
                    payload,
                },
            )
            .await
            .map_err(|error| anyhow::Error::new(GossipExchangeFailure::Request(error)))?;
        response?;
        Ok(())
    }
}

struct InterconnectGossipSocket {
    transport: InterconnectGossipTransport,
    incoming: mpsc::Receiver<GossipDatagram>,
}

#[async_trait]
impl GossipTransport for InterconnectGossipTransport {
    async fn open(&self, listen_addr: SocketAddr) -> anyhow::Result<Box<dyn GossipSocket>> {
        if listen_addr != self.inner.listen_addr {
            anyhow::bail!(
                "interconnect gossip transport was opened for {listen_addr}, expected {}",
                self.inner.listen_addr
            );
        }
        let incoming =
            self.inner.incoming_rx.lock().take().ok_or_else(|| {
                anyhow::anyhow!("interconnect gossip transport was already opened")
            })?;
        Ok(Box::new(InterconnectGossipSocket {
            transport: self.clone(),
            incoming,
        }))
    }
}

#[async_trait]
impl GossipSocket for InterconnectGossipSocket {
    async fn send(&mut self, to: SocketAddr, message: ChitchatMessage) -> anyhow::Result<()> {
        let payload = message.serialize_to_vec();
        if payload.len() > MAX_GOSSIP_MESSAGE_BYTES {
            // Chitchat discards the error of a reply it cannot send and builds the same reply
            // again on the next round, so this line is the refusal's only witness.
            warn!(
                peer = %to,
                size = payload.len(),
                bound = MAX_GOSSIP_MESSAGE_BYTES,
                "refused to send a gossip message larger than the gossip bound"
            );
            anyhow::bail!("gossip message exceeds {MAX_GOSSIP_MESSAGE_BYTES} bytes");
        }
        self.transport.enqueue(to, payload)
    }

    async fn recv(&mut self) -> anyhow::Result<(SocketAddr, ChitchatMessage)> {
        let GossipDatagram { from, payload } = self
            .incoming
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("interconnect gossip receiver shut down"))?;
        let mut remaining = payload.as_slice();
        let message = ChitchatMessage::deserialize(&mut remaining)?;
        if !remaining.is_empty() {
            anyhow::bail!("gossip message has trailing bytes");
        }
        #[cfg(feature = "testing")]
        let message = {
            let mut message = message;
            if let ChitchatMessage::Syn { digest, .. } | ChitchatMessage::SynAck { digest, .. } =
                &mut message
            {
                self.freeze_relayed_voter_digest(digest)?;
            }
            message
        };
        Ok((from, message))
    }
}

#[cfg(feature = "testing")]
impl InterconnectGossipSocket {
    fn freeze_relayed_voter_digest<D: chitchat::Serializable + chitchat::Deserializable>(
        &self,
        digest: &mut D,
    ) -> anyhow::Result<()> {
        // Chitchat keeps digest entries private. Decode and encode its current public wire
        // representation to hold just the selected heartbeat while other voters keep progressing.
        let encoded = digest.serialize_to_vec();
        let mut remaining = encoded.as_slice();
        let count = <u16 as chitchat::Deserializable>::deserialize(&mut remaining)?;
        let mut frozen = Vec::with_capacity(encoded.len());
        chitchat::Serializable::serialize(&count, &mut frozen);
        for _ in 0..count {
            let id = ChitchatId::deserialize(&mut remaining)?;
            let mut heartbeat = <u64 as chitchat::Deserializable>::deserialize(&mut remaining)?;
            let gc_version = <u64 as chitchat::Deserializable>::deserialize(&mut remaining)?;
            let max_version = <u64 as chitchat::Deserializable>::deserialize(&mut remaining)?;
            if let Some(identity) = cluster_node_identity(&id) {
                heartbeat = self
                    .transport
                    .inner
                    .fault_injection
                    .freeze_relayed_voter_heartbeat(
                        self.transport.inner.interconnect.node_id(),
                        identity,
                        heartbeat,
                    );
            }
            id.serialize(&mut frozen);
            chitchat::Serializable::serialize(&heartbeat, &mut frozen);
            chitchat::Serializable::serialize(&gc_version, &mut frozen);
            chitchat::Serializable::serialize(&max_version, &mut frozen);
        }
        *digest = D::deserialize(&mut frozen.as_slice())?;
        Ok(())
    }
}

pub async fn start_cluster(settings: ClusterSettings) -> io::Result<ClusterHandle> {
    GossipExchange::check_fits(
        &settings.interconnect,
        settings
            .prerequisites
            .consensus_floors
            .largest_management_event_bytes,
    )
    .map_err(|report| io::Error::other(report.into_error()))?;
    let node_id = settings.node_id.clone();
    // Gossip tells one run of a node from the next by this generation, and a peer ignores any
    // key-value whose version is below what it already holds for the same generation. A restart
    // publishes its address from version one again, so two restarts sharing a generation leave
    // peers on the address the earlier of them published, dialling a port nothing listens on.
    // Only the interconnect ports move across a restart, so the rest of the identity is equal and
    // the generation is the sole thing keeping the runs apart: it is taken in nanoseconds.
    let since_epoch = match nervix_primitives::time::system_time().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration,
        Err(error) => {
            Err::<(), _>(error).reported("read gossip incarnation wall clock");
            Duration::ZERO
        }
    };
    let generation_id = u64::try_from(since_epoch.as_nanos())
        .assured("nanoseconds since the epoch stay within a u64 until the year 2554");
    let advertised_targets = settings
        .interconnect
        .resolve(&settings.interconnect_advertise_addr)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let gossip_advertise_addr = advertised_targets
        .into_iter()
        .next()
        .assured("a successful resolution holds at least one target")
        .addr;
    let mut seed_routes = BTreeMap::new();
    let mut seed_nodes = BTreeSet::new();
    let has_recovered_peers = !settings.recovered_members.is_empty();
    let recovered = join_all(
        settings
            .recovered_members
            .into_iter()
            .map(|(member, endpoint)| {
                let interconnect = &settings.interconnect;
                async move {
                    let resolved = interconnect.resolve(&endpoint).await;
                    RecoveredRoute {
                        member,
                        endpoint,
                        resolved,
                    }
                }
            }),
    )
    .await;
    for route in recovered {
        match route.resolved {
            Ok(targets) => {
                for target in targets {
                    seed_nodes.insert(target.addr.to_string());
                    seed_routes.insert(
                        target.addr,
                        GossipRoute {
                            peer: GossipRoutePeer::Expected(BootstrapExpectation::RecordedMember(
                                route.member.clone(),
                            )),
                            target,
                        },
                    );
                }
            }
            Err(error) => {
                warn!(
                    endpoint = %route.endpoint,
                    error = %format!("{error:#}"),
                    "could not resolve a recovered Raft peer for gossip"
                );
            }
        }
    }
    if let Some(seed) = settings.bootstrap_host.as_deref() {
        let seed = seed
            .parse::<NodeEndpoint>()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        match settings.interconnect.resolve(&seed).await {
            Ok(targets) => {
                // A bootstrap host the operator named is expected to serve any member, even where
                // it resolves to an endpoint the stored membership recorded for one.
                for target in targets {
                    seed_nodes.insert(target.addr.to_string());
                    seed_routes.insert(
                        target.addr,
                        GossipRoute {
                            peer: GossipRoutePeer::Expected(BootstrapExpectation::AnyMember),
                            target,
                        },
                    );
                }
            }
            Err(error) if has_recovered_peers => {
                warn!(%seed, error = %format_args!("{error:#}"), "could not resolve the configured bootstrap host for gossip");
            }
            Err(error) => return Err(io::Error::other(error.into_error())),
        }
    }
    #[cfg(feature = "testing")]
    let fault_injection = settings.fault_injection.clone();
    let transport = InterconnectGossipTransport::build(
        settings.interconnect.clone(),
        gossip_advertise_addr,
        seed_routes,
        node_id.clone(),
        settings.fault_injection,
        settings.membership.gossip_receive_queue_capacity(),
    )?;
    let chitchat_id = ChitchatId {
        node_id: node_id.to_string(),
        generation_id,
        gossip_advertise_addr,
    };

    let config = chitchat::ChitchatConfig {
        chitchat_id,
        cluster_id: settings.cluster_id.clone(),
        gossip_interval: settings.membership.gossip_interval(),
        listen_addr: settings.interconnect.local_addr(),
        seed_nodes: seed_nodes.into_iter().collect(),
        failure_detector_config: settings.membership.failure_detector_config(),
        marked_for_deletion_grace_period: settings.membership.gossip_tombstone_grace_period(),
        catchup_callback: None,
        extra_liveness_predicate: None,
    };

    let initial_key_values = vec![
        (KEY_CLUSTER_ID.to_string(), settings.cluster_id.clone()),
        (KEY_NODE_ID.to_string(), node_id.to_string()),
        (
            KEY_GRPC_LISTEN_ADDR.to_string(),
            settings.grpc_listen_addr.to_string(),
        ),
        (
            KEY_GRPC_ADVERTISE_ADDR.to_string(),
            settings.client_advertise_url.to_string(),
        ),
        (
            KEY_WEB_CONSOLE_ADVERTISE_ADDR.to_string(),
            settings.console_advertise_url.to_string(),
        ),
        (
            KEY_INTERCONNECT_LISTEN_ADDR.to_string(),
            settings.interconnect.local_addr().to_string(),
        ),
        (
            KEY_INTERCONNECT_ADVERTISE_ADDR.to_string(),
            settings.interconnect_advertise_addr.to_string(),
        ),
        (
            KEY_BOOTSTRAP_HOST.to_string(),
            settings.bootstrap_host.clone().unwrap_or_default(),
        ),
        prerequisites::initial_key_value(&settings.prerequisites),
    ];

    #[cfg(not(feature = "turmoil"))]
    let starting = chitchat::spawn_chitchat(config, initial_key_values, &transport);
    #[cfg(feature = "turmoil")]
    let starting = chitchat::spawn_chitchat_with_seed(
        config,
        initial_key_values,
        &transport,
        settings.gossip_seed,
    );
    let chitchat = starting
        .await
        .map_err(|err| io::Error::other(format!("failed to start chitchat: {err}")))?;

    let events = ClusterEvents::for_session_notices(settings.session_notice_capacity);
    let chitchat_state = chitchat.chitchat();
    #[cfg(feature = "testing")]
    {
        let node_id = node_id.clone();
        let state = chitchat_state.clone();
        let closed = transport.inner.closed.clone();
        nervix_primitives::task::spawn(async move {
            closed
                .run_until_cancelled(
                    fault_injection.take_gossip_state_turns(&node_id, || state.lock()),
                )
                .await;
        });
    }
    let mut live_nodes = chitchat_state.lock().await.live_nodes_watcher();
    let subscription_interest = StdArc::new(SubscriptionInterestPublication::new());
    let subscription_interest_publisher = subscription_interest.clone();
    let prerequisites = PrerequisitesView::new();
    let prerequisites_publisher = prerequisites.clone();
    let event_tx = events.clone();
    let route_transport = transport.clone();
    let mut members = LiveMembers::of_local_run(&ClusterNodeIdentity::new(
        node_id.clone(),
        ClusterNodeIncarnation::new(generation_id),
    ));
    let peer_health_state = watch::channel(PeerHealthStateSnapshot::default()).0;
    let run_probes = watch::channel(RunProbes::default()).0;
    let node_unavailability_timeout = StdArc::new(ArcSwap::from_pointee(
        settings.membership.node_unavailability_timeout(),
    ));
    let presence = RunPresence {
        peer_health: peer_health_state.clone(),
        run_probes: run_probes.clone(),
        interval: node_unavailability_timeout.clone(),
    };
    let known_nodes = chitchat_state.clone();
    let membership_task = nervix_primitives::task::spawn(async move {
        let mut presence_changes = presence.watch();
        loop {
            nervix_primitives::task::consume_budget().await;
            let nodes = live_nodes.borrow_and_update().clone();
            // One pass publishes the interests of the nodes gossip hears and of the runs it lost
            // that this node's probes still find present, whichever of the two changed.
            let unheard = presence.unheard(&known_nodes, &nodes).await;
            subscription_interest_publisher.publish(&nodes, &unheard);
            prerequisites_publisher.publish(&nodes);
            route_transport.refresh_routes(&nodes);
            // Chitchat wakes this task for every change of a member's published keys; only a
            // change of who is live is a membership event.
            for change in members.observe(&nodes) {
                change.record();
                event_tx.offer(change);
            }
            nervix_primitives::select! {
                changed = live_nodes.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                () = presence_changes.wait_for_change() => {}
            }
        }
    });

    Ok(ClusterHandle {
        local_run: ClusterNodeIdentity::new(node_id, ClusterNodeIncarnation::new(generation_id)),
        chitchat: chitchat_state,
        subscription_interest,
        prerequisites,
        gossip_transport: transport,
        chitchat_server: Mutex::new(Some(chitchat)),
        gossip_shutdown: CancellationToken::new(),
        events,
        peer_health_state,
        run_probes,
        node_unavailability_timeout,
        membership_task: Mutex::new(Some(membership_task)),
    })
}

/// How the task that runs the gossip server ended.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum GossipServerEnd {
    /// Its task returned, as when it is told to stop.
    #[error("its task returned")]
    Returned,
    /// Its task failed, with why.
    #[error("{0}")]
    Failed(String),
}

impl ClusterHandle {
    /// This is cancelled immediately before the cluster intentionally stops its gossip server.
    pub(crate) fn gossip_shutdown_token(&self) -> CancellationToken {
        self.gossip_shutdown.clone()
    }

    /// Waits for the gossip server to end, and returns how it did. The node's shutdown of it ends
    /// it as well, so the caller decides whether that end was expected.
    pub(crate) fn gossip_server_end(&self) -> impl Future<Output = GossipServerEnd> + use<> {
        let termination = self
            .chitchat_server
            .lock()
            .as_ref()
            .map(ChitchatHandle::termination_watcher);
        async move {
            let Some(termination) = termination else {
                // This handle already stopped its gossip server, so there is none to wait for.
                return std::future::pending().await;
            };
            match termination.await {
                Ok(()) => GossipServerEnd::Returned,
                Err(error) => GossipServerEnd::Failed(format!("{error:#}")),
            }
        }
    }

    pub fn local_incarnation(&self) -> nervix_models::ClusterNodeIncarnation {
        self.local_run.incarnation()
    }

    pub async fn shutdown(&self) -> io::Result<()> {
        self.gossip_shutdown.cancel();
        self.gossip_transport.close();
        let result = self.stop_gossip_server().await;

        let membership_task = self.membership_task.lock().take();
        if let Some(membership_task) = membership_task {
            membership_task.abort();
            // The abort asked for the cancellation; the task's panic would have ended the
            // process.
            match membership_task.await {
                Ok(()) | Err(nervix_primitives::task::Cancelled) => {}
            }
        }

        result
    }

    pub(crate) async fn stop_gossip_server(&self) -> io::Result<()> {
        let chitchat_server = self.chitchat_server.lock().take();
        match chitchat_server {
            Some(chitchat_server) => chitchat_server.shutdown().await.map_err(io::Error::other),
            None => Ok(()),
        }
    }

    pub(crate) fn subscribe_events(&self) -> broadcast::Receiver<MembershipChange> {
        self.events.subscribe()
    }

    /// The identifier every node of this cluster was configured with.
    pub async fn cluster_id(&self) -> String {
        self.chitchat.lock().await.cluster_id().to_string()
    }

    pub async fn local_node_identity(&self) -> ClusterNodeIdentity {
        let chitchat = self.chitchat.lock().await;
        let identity = chitchat.self_chitchat_id();
        ClusterNodeIdentity::new(
            ClusterNodeName::parse(&identity.node_id)
                .assured("the local Chitchat identity was built from a validated node name"),
            ClusterNodeIncarnation::new(identity.generation_id),
        )
    }

    pub(crate) async fn subscribe_live_node_states(
        &self,
    ) -> nervix_primitives::unmodeled::sync::watch::Receiver<BTreeMap<ChitchatId, NodeState>> {
        Self::live_node_changes_after(self.chitchat.lock().await.live_nodes_watcher())
    }

    /// A subscription to the live set that an owner keeps for as long as it waits on it.
    pub(crate) async fn watch_live_nodes(&self) -> LiveNodeWatcher {
        LiveNodeWatcher {
            states: self.subscribe_live_node_states().await,
        }
    }

    /// A subscription to the live set, made from the receiver Chitchat hands out.
    ///
    /// Chitchat keeps one receiver and never marks what it published as seen, and a clone keeps
    /// the version of the receiver it was cloned from, so the subscription marks the current set
    /// seen: it reports the changes made after it, not every publication before it.
    fn live_node_changes_after(
        mut watcher: nervix_primitives::unmodeled::sync::watch::Receiver<
            BTreeMap<ChitchatId, NodeState>,
        >,
    ) -> nervix_primitives::unmodeled::sync::watch::Receiver<BTreeMap<ChitchatId, NodeState>> {
        watcher.mark_unchanged();
        watcher
    }

    pub(crate) async fn subscribe_state_changes(&self) -> ClusterStateWatcher<'_> {
        ClusterStateWatcher {
            live_node_states: self.subscribe_live_node_states().await,
            peer_health_state: self.subscribe_peer_health_state(),
            present_runs: self.subscribe_present_runs(),
        }
    }

    /// Holds this node's gossip state until the returned guard drops, as a gossip round or a status
    /// read briefly does, so a test can queue another task's read of that state behind it.
    #[cfg(test)]
    pub(crate) async fn hold_gossip_state(&self) -> impl Send + 'static {
        StdArc::clone(&self.chitchat).lock_owned().await
    }

    pub async fn status_lines(&self) -> Vec<String> {
        let chitchat_handle = self.chitchat.clone();
        let chitchat = chitchat_handle.lock().await;
        let self_id = chitchat.self_chitchat_id().clone();
        let cluster_id = chitchat.cluster_id().to_string();
        let self_state = chitchat.node_state(&self_id).cloned();
        let mut live_nodes = BTreeMap::new();
        for node_id in chitchat.live_nodes() {
            if *node_id == self_id {
                continue;
            }
            let Some(state) = chitchat.node_state(node_id) else {
                continue;
            };
            live_nodes.insert(node_id.clone(), state.clone());
        }
        let seed_nodes = chitchat
            .seed_nodes()
            .into_iter()
            .map(|addr| addr.to_string())
            .collect::<Vec<_>>();
        drop(chitchat);
        let mut out = Vec::new();
        out.push(format!("cluster_id: {cluster_id}"));
        out.push(format!("seed_nodes: {}", join_or_none(&seed_nodes)));
        out.push("self:".to_string());
        if let Some(self_state) = self_state {
            out.extend(render_node_state_lines(&self_id, &self_state));
        }
        out.push("live_nodes:".to_string());
        for (node_id, state) in live_nodes {
            out.extend(render_node_state_lines(&node_id, &state));
        }
        out
    }

    pub fn interconnect_status_section(&self) -> Vec<String> {
        self.peer_health_status_lines()
    }

    pub async fn gossip_state(&self) -> GossipState {
        let chitchat_handle = self.chitchat.clone();
        let chitchat = chitchat_handle.lock().await;
        let live_nodes = current_live_nodes(&chitchat);
        let live_node_ids = live_nodes.keys().cloned().collect::<BTreeSet<_>>();

        let dead_node_identities = chitchat
            .dead_nodes()
            .filter_map(cluster_node_identity)
            .collect::<BTreeSet<_>>();
        let dead_node_ids = dead_node_identities
            .iter()
            .map(|identity| identity.node_id().clone())
            .filter(|node_id| !live_node_ids.contains(node_id))
            .collect();

        GossipState {
            live_nodes: live_nodes.into_values().collect(),
            dead_node_ids,
            dead_node_identities,
        }
    }

    /// Every known incarnation with usable advertisements, including a recently dead one.
    pub(crate) async fn known_nodes(&self) -> BTreeMap<ClusterNodeName, GossipNode> {
        let chitchat = self.chitchat.lock().await;
        current_known_nodes(&chitchat)
    }

    /// One live node as gossip currently describes it, with the endpoints it advertises.
    pub async fn live_node(&self, node: &ClusterNodeName) -> Option<GossipNode> {
        let chitchat_handle = self.chitchat.clone();
        let chitchat = chitchat_handle.lock().await;
        let mut live_nodes = current_live_nodes(&chitchat);
        live_nodes.remove(node)
    }

    /// Current topology with established targets retained until application health fails, and with
    /// every member whose recorded run answers this node's probes.
    ///
    /// Membership reconciliation consumes [`Self::gossip_state`] directly. Runtime coordination
    /// uses this availability view so a gossip lapse or unknown observation cannot remove a
    /// previously established peer before its application-health interval expires, and a member
    /// gossip never introduced still takes part. Placement reads neither.
    pub(crate) async fn availability_state(&self) -> GossipState {
        let mut state = self.gossip_state().await;
        let known_nodes = self.known_nodes().await;
        self.peer_health_snapshot()
            .retain_known_nodes(&mut state, &known_nodes);
        run_probes::list_present_runs(&mut state, self.present_runs(), &known_nodes);
        state
    }

    pub async fn live_node_ids(&self) -> Vec<ClusterNodeName> {
        let gossip = self.availability_state().await;
        gossip.live_node_ids().into_iter().collect()
    }

    /// Advertises that this process incarnation is terminating, and returns when it did.
    pub async fn mark_local_terminating(&self) -> TerminatingAdvertisement {
        let chitchat_handle = self.chitchat.clone();
        let mut chitchat = chitchat_handle.lock().await;
        let local_id = chitchat.self_chitchat_id().clone();
        chitchat.self_node_state().set(KEY_TERMINATING, "1");
        info!(
            node_id = local_id.node_id,
            incarnation = local_id.generation_id,
            "advertised terminating process incarnation"
        );
        TerminatingAdvertisement {
            advertised_at: Instant::now(),
        }
    }

    /// Keeps this node gossiping until `propagation` has passed since `advertisement`, so its
    /// peers hear that it is terminating before it leaves. A node that leaves sooner looks to its
    /// peers like a live peer whose gossip lapsed, eligible for new placements, until their health
    /// interval for it ends. It waits nothing once that much time has passed, and nothing when no
    /// live peer remains to hear it.
    pub async fn let_terminating_advertisement_propagate(
        &self,
        advertisement: TerminatingAdvertisement,
        propagation: Duration,
    ) {
        let Some(remaining) = advertisement.propagation_remaining(propagation) else {
            return;
        };
        if !self.has_live_peer().await {
            return;
        }
        debug!(
            remaining = ?remaining,
            "keeping gossip running until peers hear that this node is terminating"
        );
        nervix_primitives::expect_lint!(nervix::undeclared_timer, "Stopping node keeps gossiping two rounds so peers hear terminating. https://app.clickup.com/t/86bd72dnh", nervix_primitives::time::sleep(remaining)).await;
    }

    /// Whether gossip lists a live node besides this one.
    async fn has_live_peer(&self) -> bool {
        let chitchat_handle = self.chitchat.clone();
        let chitchat = chitchat_handle.lock().await;
        let local_node_id = chitchat.self_chitchat_id().node_id.clone();
        let live_nodes = current_live_nodes(&chitchat);
        live_nodes
            .keys()
            .any(|node_id| node_id.as_str() != local_node_id)
    }

    /// Whether this process incarnation has advertised that it is terminating. It reads the
    /// node's own state, so the answer never waits for gossip to carry the advertisement, and an
    /// incarnation keeps the advertisement until it exits.
    pub async fn local_incarnation_is_terminating(&self) -> bool {
        let chitchat_handle = self.chitchat.clone();
        let mut chitchat = chitchat_handle.lock().await;
        chitchat.self_node_state().get(KEY_TERMINATING).is_some()
    }

    /// Makes this node's advertised interest in `relay` match `interested`, which is read while
    /// the node's gossip state is locked.
    ///
    /// Writes are ordered by that lock, so callers that change what `interested` reads and then
    /// call this leave the advertisement matching their latest change, whatever order their calls
    /// run in: a call that finishes late publishes the current answer rather than its own.
    pub async fn reconcile_local_subscription_interest<F>(
        &self,
        domain: &str,
        relay: &str,
        interested: F,
    ) where
        F: FnOnce() -> bool,
    {
        let key = subscription_interest_key(domain, relay);
        let chitchat_handle = self.chitchat.clone();
        let mut chitchat = chitchat_handle.lock().await;
        let state = chitchat.self_node_state();
        let advertised = state.contains_key(&key);
        let interested = interested();
        if interested == advertised {
            return;
        }
        if interested {
            state.set(key, "1");
        } else {
            state.delete(&key);
        }
    }

    /// The version of this node's current interest advertisement, absent after withdrawal.
    pub(crate) async fn local_subscription_interest_version(
        &self,
        domain: &str,
        relay: &str,
    ) -> Option<u64> {
        let key = subscription_interest_key(domain, relay);
        let chitchat_handle = self.chitchat.clone();
        let mut chitchat = chitchat_handle.lock().await;
        let state = chitchat.self_node_state();
        let advertisement = state.get_versioned(&key)?;
        if advertisement.is_deleted() {
            return None;
        }
        Some(advertisement.version)
    }

    /// Whether this node's own gossip state advertises interest in `relay`.
    #[cfg(test)]
    pub(crate) async fn advertises_subscription_interest(&self, domain: &str, relay: &str) -> bool {
        self.local_subscription_interest_version(domain, relay)
            .await
            .is_some()
    }

    /// Read the membership writer's immutable identity publication without a gossip lock.
    pub(crate) fn live_node_incarnation(
        &self,
        node: &ClusterNodeName,
    ) -> Option<ClusterNodeIncarnation> {
        self.subscription_interest.live_run(node)
    }

    pub(crate) fn subscription_interest_index(&self) -> Guard<StdArc<SubscriptionInterestIndex>> {
        self.subscription_interest.load()
    }

    /// The subscription interest publication as a relay owner keeps it, taken once as the owner's
    /// node attaches to its cluster, so a fan-out that a subscriber node holds back can end once
    /// that node withdraws its interest.
    pub(crate) fn subscription_interest_watch(&self) -> SubscriptionInterestWatch {
        SubscriptionInterestWatch {
            publication: self.subscription_interest.clone(),
            changes: self.subscription_interest.changed.subscribe(),
        }
    }

    /// The runs the member list names from now on, taken once by the task that ends what a node's
    /// earlier run left on this node.
    pub(crate) fn live_runs_watch(&self) -> LiveRunsWatch {
        LiveRunsWatch::new(self.subscription_interest.clone())
    }

    /// The nodes that may own a relay whose rows a subscription here is to receive: every node
    /// gossip calls live, one that application health finds unavailable included, and every node
    /// this node's probes still find present though gossip lost it.
    pub(crate) async fn possible_relay_owners(&self) -> BTreeSet<ClusterNodeName> {
        let mut nodes = self.gossip_state().await.live_node_ids();
        nodes.extend(self.live_node_ids().await);
        nodes
    }

    /// Wait until this node's subscription interest index contains the interest advertised by the exact
    /// subscriber incarnation at or beyond the requested interest key version. The interconnect
    /// request that calls this method owns the deadline.
    pub(crate) async fn wait_for_subscription_interest(
        &self,
        subscriber: &ClusterNodeIdentity,
        domain: &str,
        relay: &str,
        minimum_version: u64,
    ) {
        self.subscription_interest
            .wait_for(subscriber, domain, relay, minimum_version)
            .await;
    }

    pub(crate) fn replace_peer_health_endpoints(
        &self,
        endpoints: impl IntoIterator<Item = PeerHealthEndpoint>,
        observed_live_nodes: &BTreeSet<ClusterNodeName>,
    ) -> Vec<PeerHealthProbeTarget> {
        let now = Instant::now();
        let endpoints = endpoints.into_iter().collect::<Vec<_>>();
        let mut targets = Vec::new();
        self.peer_health_state.send_if_modified(|snapshot| {
            let previous_revision = snapshot.revision();
            targets = snapshot.replace_endpoints(
                endpoints.clone(),
                observed_live_nodes,
                now,
                self.node_unavailability_timeout(),
            );
            snapshot.revision() != previous_revision
        });
        targets
    }

    pub(crate) async fn record_peer_health_result(
        &self,
        result: PeerHealthProbeResult,
    ) -> PeerHealthResultDisposition {
        let chitchat = self.chitchat.lock().await;
        let current_known_nodes = current_known_nodes(&chitchat);
        let Some(current_node) = current_known_nodes.get(result.target.node_id()) else {
            return PeerHealthResultDisposition::Superseded;
        };
        if !result.target.matches_gossip_node(current_node) {
            return PeerHealthResultDisposition::Superseded;
        }
        let mut disposition = PeerHealthResultDisposition::Superseded;
        self.peer_health_state.send_if_modified(|snapshot| {
            disposition =
                snapshot.record_result(result.clone(), self.node_unavailability_timeout());
            matches!(disposition, PeerHealthResultDisposition::Published { .. })
        });
        disposition
    }

    pub(crate) fn peer_health_snapshot(&self) -> PeerHealthSnapshot {
        effective_peer_health(&self.peer_health_state, self.node_unavailability_timeout())
    }

    fn peer_health_status_lines(&self) -> Vec<String> {
        let effective = self.peer_health_snapshot();
        let now = Instant::now();
        let retained = self.peer_health_state.borrow();
        if retained.peers.is_empty() {
            return vec!["- (none)".to_string()];
        }
        retained
            .peers
            .iter()
            .map(|(node_id, peer)| {
                let status = match effective.status(node_id) {
                    Some(ProbeStanding::Healthy) => "connected",
                    Some(ProbeStanding::Failure) => "probe-failed",
                    Some(ProbeStanding::Unavailable) => "unavailable",
                    Some(
                        ProbeStanding::Unobserved
                        | ProbeStanding::Stale
                        | ProbeStanding::Inconclusive,
                    )
                    | None => "unknown",
                };
                let outcome = match effective.latest_outcome(node_id) {
                    Some(PeerHealthObservationKind::Healthy) => "healthy",
                    Some(PeerHealthObservationKind::Failure) => "failure",
                    Some(PeerHealthObservationKind::CapacityExhausted) => "capacity-exhausted",
                    None => "none",
                };
                let observation_age = match effective.observed_at(node_id) {
                    Some(observed_at) => match now.checked_duration_since(observed_at) {
                        Some(age) => format!("{age:?}"),
                        None => "unknown".to_string(),
                    },
                    None => "none".to_string(),
                };
                format!(
                    "- {node_id}: addr={} generation={} observation={outcome} \
                     observation_age={observation_age} status={status}",
                    peer.target.endpoint(),
                    peer.target.endpoint_generation(),
                )
            })
            .collect()
    }

    fn subscribe_peer_health_state(&self) -> PeerHealthStateWatcher<'_> {
        PeerHealthStateWatcher::new(
            self.peer_health_state.subscribe(),
            &self.node_unavailability_timeout,
        )
    }
}

/// The peer health `state` holds as it stands now, judged by `interval`.
fn effective_peer_health(
    state: &watch::Sender<PeerHealthStateSnapshot>,
    interval: Duration,
) -> PeerHealthSnapshot {
    let now = Instant::now();
    let mut effective = None;
    state.send_if_modified(|snapshot| {
        let previous_revision = snapshot.revision();
        effective = Some(snapshot.effective_snapshot(now, interval));
        snapshot.revision() != previous_revision
    });
    effective.assured("the peer-health watch update closure always publishes its snapshot")
}

fn subscription_interest_key(domain: &str, relay: &str) -> String {
    format!("{KEY_SUBSCRIPTION_INTEREST_PREFIX}{domain}:{relay}")
}

fn subscription_interest_from_key(key: &str) -> Option<(&str, &str)> {
    let coordinates = key.strip_prefix(KEY_SUBSCRIPTION_INTEREST_PREFIX)?;
    let (domain, relay) = coordinates.split_once(':')?;
    if domain.is_empty() || relay.is_empty() {
        return None;
    }
    Some((domain, relay))
}

fn cluster_node_identity(node_id: &ChitchatId) -> Option<ClusterNodeIdentity> {
    Some(ClusterNodeIdentity::new(
        ClusterNodeName::parse(&node_id.node_id).ok()?,
        ClusterNodeIncarnation::new(node_id.generation_id),
    ))
}

fn join_or_none(items: &[String]) -> String {
    if items.is_empty() {
        "(none)".to_string()
    } else {
        items.join(", ")
    }
}

fn render_node_state_lines(node_id: &ChitchatId, state: &NodeState) -> Vec<String> {
    vec![
        format!("- node_id: {}", node_id.node_id),
        format!("  gossip_addr: {}", node_id.gossip_advertise_addr),
        format!("  terminating: {}", state.get(KEY_TERMINATING).is_some()),
        format!(
            "  grpc_listen_addr: {}",
            state.get(KEY_GRPC_LISTEN_ADDR).unwrap_or("<unknown>")
        ),
        format!(
            "  grpc_advertise_addr: {}",
            state.get(KEY_GRPC_ADVERTISE_ADDR).unwrap_or("<unknown>")
        ),
        format!(
            "  web_console_advertise_addr: {}",
            state
                .get(KEY_WEB_CONSOLE_ADVERTISE_ADDR)
                .unwrap_or("<unknown>")
        ),
        format!(
            "  interconnect_listen_addr: {}",
            state
                .get(KEY_INTERCONNECT_LISTEN_ADDR)
                .unwrap_or("<unknown>")
        ),
        format!(
            "  interconnect_advertise_addr: {}",
            state
                .get(KEY_INTERCONNECT_ADVERTISE_ADDR)
                .unwrap_or("<unknown>")
        ),
        format!(
            "  bootstrap_host: {}",
            match state.get(KEY_BOOTSTRAP_HOST) {
                Some(value) if !value.is_empty() => value,
                _ => "(none)",
            }
        ),
    ]
}

/// The peer `state` describes, or `None` when this build does not accept its node identity.
///
/// Gossip converges field by field, so each advertised endpoint is reported only once the peer has
/// published a value this build accepts. Until then that endpoint is unavailable and the next round
/// reads it again.
fn to_gossip_node(node_id: &ChitchatId, state: &NodeState) -> Option<GossipNode> {
    let identity = cluster_node_identity(node_id)?;
    let parameters: Option<nervix_models::ClusterParameterPublication> = state
        .get(KEY_CLUSTER_PARAMETERS)
        .and_then(|text| serde_json::from_str(text).ok());
    Some(GossipNode {
        licensing: state
            .get(licensing::KEY_LICENSING_CONNECTIVITY)
            .and_then(|text| serde_json::from_str(text).ok()),
        parameters,
        node_id: identity.node_id().clone(),
        incarnation: identity.incarnation(),
        terminating: state.get(KEY_TERMINATING).is_some(),
        client_url: advertised_service_url(state, KEY_GRPC_ADVERTISE_ADDR),
        console_url: advertised_service_url(state, KEY_WEB_CONSOLE_ADVERTISE_ADDR),
        interconnect_endpoint: advertised_endpoint(state),
        prerequisites: prerequisites::advertised_prerequisites(&identity, state),
    })
}

/// The interconnect endpoint `state` advertises, or `None` while it is unavailable.
///
/// A peer that has not published the key yet, or published one this build cannot read, has no
/// endpoint to offer until a later gossip round replaces it.
fn advertised_endpoint(state: &NodeState) -> Option<NodeEndpoint> {
    let published = state.get(KEY_INTERCONNECT_ADVERTISE_ADDR)?;
    let Ok(endpoint) = published.parse::<NodeEndpoint>() else {
        return None;
    };
    Some(endpoint)
}

/// The service URL `state` advertises under `key`, or `None` while it is unavailable.
fn advertised_service_url(state: &NodeState, key: &str) -> Option<NodeServiceUrl> {
    let published = state.get(key)?;
    let Ok(url) = published.parse::<NodeServiceUrl>() else {
        return None;
    };
    Some(url)
}

fn current_live_nodes(chitchat: &Chitchat) -> BTreeMap<ClusterNodeName, GossipNode> {
    let self_id = chitchat.self_chitchat_id();
    let mut live_nodes = BTreeMap::new();
    if let Some(state) = chitchat.node_state(self_id)
        && let Some(node) = to_gossip_node(self_id, state)
    {
        live_nodes.insert(node.node_id.clone(), node);
    }

    for node_id in chitchat.live_nodes() {
        if node_id == self_id {
            continue;
        }
        if let Some(state) = chitchat.node_state(node_id)
            && let Some(node) = to_gossip_node(node_id, state)
        {
            match live_nodes.entry(node.node_id.clone()) {
                std::collections::btree_map::Entry::Occupied(mut current) => {
                    if node.incarnation > current.get().incarnation {
                        current.insert(node);
                    }
                }
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(node);
                }
            }
        }
    }
    live_nodes
}

fn current_known_nodes(chitchat: &Chitchat) -> BTreeMap<ClusterNodeName, GossipNode> {
    let mut known_nodes: BTreeMap<ClusterNodeName, GossipNode> = BTreeMap::new();
    for (node_id, state) in chitchat.node_states() {
        let Some(node) = to_gossip_node(node_id, state) else {
            continue;
        };
        match known_nodes.entry(node.node_id.clone()) {
            std::collections::btree_map::Entry::Occupied(mut current) => {
                if node.incarnation > current.get().incarnation {
                    current.insert(node);
                }
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(node);
            }
        }
    }
    known_nodes
}

pub fn derive_peer_addr(grpc_addr: SocketAddr) -> Option<SocketAddr> {
    let port = grpc_addr.port().checked_add(1)?;
    Some(SocketAddr::new(grpc_addr.ip(), port))
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod subscription_interest_shuttle_tests;
