//! The cluster-wide hold that stops an entity before its configuration changes.
//!
//! Layer: control plane.
//!
//! - **Owns.** Engaging and releasing entity gates on every node, the drain each gate waits for,
//!   and the report a caller reads while it waits.
//! - **Depends on.** The interconnect to reach every node, the runtime for the local gate, and
//!   consensus for the durable owner of a domain's mutation that a test-forced drain timeout
//!   follows.
//! - **Must not know.** Why the caller is altering the entity.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use arch_into::ArchInto;
use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use meticulous::OptionExt as _;
use nervix_interconnect::{
    DomainDrainStatusEnvelope, DomainRestEnvelope, EmitterPublishingDrainStateEnvelope,
    EmitterPublishingDrainStatusEnvelope, EntityDrainRequest, EntityDrainStatusEnvelope,
    EntityDrainStep, EntityGatePurpose, EntityGateReleaseRequest as RemoteEntityGateReleaseRequest,
    EntityGateReleaseResponse as RemoteEntityGateReleaseResponse,
    EntityGateRequest as RemoteEntityGateRequest, EntityGateResponse as RemoteEntityGateResponse,
    ExchangeDeadline, RemoteOperationFailure, RemoteOperationSubject, RequestError, RetryEnd,
};
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, DomainName, EntityGateTargets, GateOperation, MoveStep,
    PauseRequirement, QuiesceSubgraph, RelayName, UnitKind,
};
use nervix_primitives::{
    sync::{CancellationToken, watch},
    time::sleep_until,
};
use tracing::{debug, warn};

use super::{
    AppError,
    domain_lifecycle::DomainAlterError,
    owed_request::{self, CommittedMember, Owed, Sent},
    session_service::SessionServiceImpl,
    transaction::{QuiescenceAttempt, TransactionStepImpactRecorder},
};
use crate::{
    registry::{
        EntityGateEngagementOrder, EntityHoldDrain, EntityHoldOrder, EntityHoldPhase,
        RecordCarriers,
    },
    runtime::{
        DomainDrainStatus, DomainRestStatus, EntityDrainStatus, EntityGateLease, HeldEntityDrain,
    },
};

mod drain_exchange;
mod hold_endings;
mod record_delivery;
pub(super) use drain_exchange::{
    AskAgain, AskedDrain, AskedPeer, DrainAskError, DrainPeers, UnansweredDrain,
};
pub(super) use hold_endings::HoldEndings;
use record_delivery::WaitingParticipants;

#[derive(Debug, Clone, Copy, strum::Display)]
pub(in crate::application) enum EntityGateControlOperation {
    EntityDrainStatus,
    Release,
}

#[derive(Debug, thiserror::Error)]
pub(in crate::application) enum EntityGateControlError {
    #[error("failed to request {operation} for domain '{domain}' from node '{node}'")]
    Request {
        operation: EntityGateControlOperation,
        domain: DomainName,
        node: ClusterNodeName,
    },
    #[error("{operation} failed: {failure}")]
    Remote {
        operation: EntityGateControlOperation,
        failure: RemoteOperationFailure,
    },
    #[error("failed to release local entity gate in domain '{domain}'")]
    LocalRelease { domain: DomainName },
    #[error("server stopped while releasing entity gates in domain '{domain}'")]
    ReleaseInterrupted { domain: DomainName },
    #[error(
        "the holds of a recorded move in domain '{domain}' end by the move's record, not by a \
         release"
    )]
    EndsByRecord { domain: DomainName },
}

/// What a paused domain's drain still waited for when its ceiling passed.
#[derive(Debug, Clone)]
pub(in crate::application) struct DrainOutstanding {
    pub(in crate::application) domain: DomainName,
    /// The first node, in name order, whose part had not drained, or nothing when a test forced
    /// the drain to time out.
    pub(in crate::application) pending: Option<PendingPart<DomainDrainStatusEnvelope>>,
}

/// One node's part of a drain that had not drained when the drain's ceiling passed.
#[derive(Debug, Clone)]
pub(in crate::application) struct PendingPart<Reading> {
    pub(in crate::application) node: ClusterNodeName,
    pub(in crate::application) reading: PendingReading<Reading>,
}

/// What a drain's coordinator knew about a node's part when the drain's ceiling passed.
#[derive(Debug, Clone)]
pub(in crate::application) enum PendingReading<Reading> {
    /// What the node last announced holding.
    Holds(Reading),
    /// The node announced nothing since it was last asked.
    Unannounced,
    /// The node's question ended without an answer, and the node could not be asked again in time.
    /// The question's report is beneath the timeout.
    Unanswered,
}

impl std::fmt::Display for DrainOutstanding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let domain = self.domain.as_str();
        let Some(PendingPart { node, reading }) = &self.pending else {
            return write!(formatter, "timed out draining domain '{domain}'");
        };
        match reading {
            PendingReading::Holds(status) => {
                let unit_work = match &status.rest {
                    Some(rest) => rest.unit_work,
                    None => 0,
                };
                let total = [
                    status.active_ingestors,
                    status.active_generators,
                    status.outstanding_acks,
                    status.buffered_emitter_messages,
                    unit_work,
                ]
                .into_iter()
                .try_fold(0_u64, u64::checked_add)
                .assured("every count totals work items this cluster already holds in memory");
                write!(
                    formatter,
                    "timed out draining domain '{domain}' on node '{node}': {total} outstanding \
                     work item(s) (ingestors={}, generators={}, acknowledgements={}, \
                     emitter_buffers={}",
                    status.active_ingestors,
                    status.active_generators,
                    status.outstanding_acks,
                    status.buffered_emitter_messages,
                )?;
                if status.rest.is_some() {
                    write!(formatter, ", unit_work={unit_work}")?;
                }
                write!(
                    formatter,
                    "{})",
                    emitter_publishing_drain_summary(&status.emitter_publishing)
                )
            }
            PendingReading::Unannounced => write!(
                formatter,
                "timed out draining domain '{domain}': node '{node}' announced nothing since it \
                 was asked, as it does until it applies the pause"
            ),
            PendingReading::Unanswered => write!(
                formatter,
                "timed out draining domain '{domain}': the drain question to node '{node}' ended \
                 without an answer"
            ),
        }
    }
}

fn emitter_publishing_drain_summary(statuses: &[EmitterPublishingDrainStatusEnvelope]) -> String {
    if statuses.is_empty() {
        return String::new();
    }
    let statuses = statuses
        .iter()
        .map(|status| {
            let emitter = status.emitter.as_str();
            let publisher = match status.unit.kind() {
                UnitKind::Single => emitter.to_owned(),
                UnitKind::Instance(index) => format!("{emitter} instance {index}"),
                UnitKind::Partition(partition) => format!("{emitter} partition {partition}"),
            };
            let mut detail = format!(
                "{publisher}:{}(pending={}",
                status.state.as_str(),
                status.pending_messages,
            );
            if let Some(backoff) = status.retry_backoff_millis {
                detail.push_str(&format!(", retry_backoff_ms={backoff}"));
            }
            if let Some(wait) = status.retry_wait_millis {
                detail.push_str(&format!(", retry_wait_ms={wait}"));
            }
            detail.push(')');
            detail
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(", publishing=[{statuses}]")
}

/// What a node announces about its part of a paused domain.
pub(in crate::application) fn domain_drain_status_envelope(
    status: DomainDrainStatus,
) -> DomainDrainStatusEnvelope {
    let emitter_publishing = status
        .emitter_publishing
        .into_iter()
        .map(emitter_publishing_drain_status_envelope)
        .collect();
    DomainDrainStatusEnvelope {
        active_ingestors: status.active_ingestors.arch_into(),
        active_generators: status.active_generators.arch_into(),
        outstanding_acks: status.outstanding_acks.arch_into(),
        buffered_emitter_messages: status.buffered_emitter_messages.arch_into(),
        emitter_publishing,
        rest: status.rest.map(domain_rest_envelope),
    }
}

fn domain_rest_envelope(rest: DomainRestStatus) -> DomainRestEnvelope {
    DomainRestEnvelope {
        unit_work: rest.unit_work.arch_into(),
        waiting_record: rest.waiting_record,
        new_rows: rest.new_rows,
    }
}

fn emitter_publishing_drain_status_envelope(
    status: crate::runtime::EmitterPublishingDrainStatus,
) -> EmitterPublishingDrainStatusEnvelope {
    EmitterPublishingDrainStatusEnvelope {
        emitter: status.emitter,
        unit: status.unit,
        state: match status.state {
            crate::runtime::EmitterPublishingDrainState::AwaitingConfirmation => {
                EmitterPublishingDrainStateEnvelope::AwaitingConfirmation
            }
            crate::runtime::EmitterPublishingDrainState::RetryingInfrastructure => {
                EmitterPublishingDrainStateEnvelope::RetryingInfrastructure
            }
            crate::runtime::EmitterPublishingDrainState::RetryingCommit => {
                EmitterPublishingDrainStateEnvelope::RetryingCommit
            }
        },
        pending_messages: status.pending_messages.arch_into(),
        retry_backoff_millis: status
            .retry_backoff
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)),
        retry_wait_millis: status
            .retry_wait
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)),
    }
}

/// What a participant's release of its hold follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum HoldRelease {
    /// Nothing: the hold ends as soon as it is released.
    AtOnce,
    /// The revision what became of the hold's planned move is settled at.
    SettledAt(u64),
}

impl HoldRelease {
    /// The revision the release follows, if it follows one.
    const fn settled_at(self) -> Option<u64> {
        match self {
            Self::AtOnce => None,
            Self::SettledAt(revision) => Some(revision),
        }
    }
}

/// Why a node holds an entity gate, as the leader names it to the node.
fn engagement_reason(purpose: EntityGatePurpose) -> &'static str {
    match purpose {
        EntityGatePurpose::ModelAlteration => "leader-orchestrated entity alteration",
        EntityGatePurpose::PartitionChange => "leader-orchestrated partition count change",
        EntityGatePurpose::OwnershipHandoff => "leader-orchestrated ownership handoff",
        EntityGatePurpose::IngestorLayoutChange => "leader-orchestrated ingestor layout change",
        EntityGatePurpose::DepartingIngestorUnits => "leader-orchestrated departing ingestor drain",
        EntityGatePurpose::WasmStateReset(_) => "leader-orchestrated WASM guest-state reset",
    }
}

pub(in crate::application) struct ClusterEntityGate {
    /// What the gate's holds are kept for.
    pub(in crate::application) held_for: GateOperation,
    pub(in crate::application) domain: DomainName,
    /// Nodes whose gate engagement was attempted and not yet released. Membership decides both
    /// what still needs releasing and what a repeated attempt must not duplicate, so this is a set.
    nodes: BTreeSet<ClusterNodeName>,
    /// Non-required participants omitted from the hold because their recorded run was lost or they
    /// left the live set before engaging.
    skipped_lost: BTreeSet<ClusterNodeName>,
    purpose: EntityGatePurpose,
    /// What a release of the gate's holds follows, or nothing while the holds of a recorded move
    /// end by the move's record: each participant ends its hold once it applies the move's end.
    release: Option<HoldRelease>,
    /// When the gate has drained.
    drain: EntityHoldDrain,
    /// Where the records the gate's ingestors wait for can be. These nodes hold nothing for the
    /// gate unless they are among `nodes` too.
    carriers: RecordCarriers,
    /// Nodes the caller no longer waits for, whose release is sent again until they confirm it.
    background_releases: BTreeSet<ClusterNodeName>,
    impact_attempt: Option<QuiescenceAttempt>,
    release_owner: Option<SessionServiceImpl>,
    /// The phases that led to this hold of a planned move, until the whole hold has drained. What a
    /// phase froze stays frozen under it until then, and whoever gives this hold up gives them up
    /// with it.
    phases: Vec<ClusterEntityGate>,
}

enum EntityGateEngagementOutcome {
    Confirmed,
    TargetLeft(String),
    Rejected(String),
    Uncertain(String),
}

impl EntityGateEngagementOutcome {
    fn message(&self) -> &str {
        match self {
            Self::Confirmed => "entity gate engagement confirmed",
            Self::TargetLeft(message) | Self::Rejected(message) | Self::Uncertain(message) => {
                message
            }
        }
    }
}

struct PendingClusterEntityGateRelease {
    held_for: GateOperation,
    domain: DomainName,
    nodes: BTreeSet<ClusterNodeName>,
    release: HoldRelease,
}

/// What became of one node's release while the caller waited for it.
struct AwaitedRelease {
    node: ClusterNodeName,
    outcome: AwaitedOutcome,
}

enum AwaitedOutcome {
    /// The node confirmed the release.
    Confirmed,
    /// The node became unavailable, or the live set no longer lists it, so it cannot confirm the
    /// release while the caller waits.
    Unavailable,
    /// The node answered with a failure that every later release meets the same way.
    Refused(Report<EntityGateControlError>),
    /// This node's transport stopped.
    Interrupted,
}

/// One entity-gate engagement the leader asks a node to perform: the operation it belongs to, the
/// domain relays and entities it freezes, how long the node may take, and why. The local and remote
/// paths consume the same value, so the two cannot describe different gates.
#[derive(Clone, Copy)]
struct EntityGateEngagement<'a> {
    held_for: &'a GateOperation,
    domain: &'a DomainName,
    relays: &'a [RelayName],
    targets: &'a EntityGateTargets,
    purpose: EntityGatePurpose,
    deadline: nervix_primitives::time::Instant,
    reason: &'a str,
    required_revision: Option<u64>,
}

/// The nodes an entity gate asks to hold it. A node the cluster marks unavailable is never asked:
/// it cannot answer, and asking it would only spend the gate's deadline.
#[derive(Clone, Copy)]
pub(in crate::application) enum EntityGateParticipants<'a> {
    /// Every available node and the coordinator itself.
    EveryAvailableNode,
    /// The available nodes among these, which the coordinator itself is one of only when it is
    /// named.
    AvailableAmong(&'a BTreeSet<ClusterNodeName>),
}

/// What one cluster-wide entity gate holds: the relays and entities of a domain it fences, why,
/// what its holds are kept for, which nodes it asks to hold them and in which order, and where the
/// records it waits for can be.
#[derive(Clone, Copy)]
pub(in crate::application) struct ClusterEntityGateScope<'a> {
    pub(in crate::application) domain: &'a DomainName,
    pub(in crate::application) relays: &'a [RelayName],
    pub(in crate::application) targets: &'a EntityGateTargets,
    pub(in crate::application) purpose: EntityGatePurpose,
    pub(in crate::application) holder: GateHolder<'a>,
    pub(in crate::application) participants: EntityGateParticipants<'a>,
    /// Participants whose departure from the cluster must fail the engagement rather than dropping
    /// them from the hold, such as the former owners of a planned move's units.
    pub(in crate::application) required_live_nodes: &'a [ClusterNodeName],
    /// Where the records of the ingestors the gate holds can wait to be finished. These nodes are
    /// asked to deliver them for as long as a participant waits for their acknowledgements.
    pub(in crate::application) carriers: &'a RecordCarriers,
    /// The order in which the gate engages the nodes that hold it: a node that hands batches to the
    /// owner of a relay the gate closes goes before that owner.
    pub(in crate::application) engagement_order: &'a EntityGateEngagementOrder,
}

/// What the holds of one cluster-wide entity gate are kept for.
#[derive(Clone, Copy)]
pub(in crate::application) enum GateHolder<'a> {
    /// An operation this coordinator runs, under a coordination identity the gate draws.
    Coordinator,
    /// A step of a recorded move, whose holds end by the move's record.
    Move(&'a MoveStep),
}

/// What one phase of a hold, an alteration's or a planned move's, engages of the subgraph pause
/// `planned` requires: the nodes the phase drains and the boundaries it closes. Any other pause has
/// no phases to report.
fn phase_requirement(
    planned: &PauseRequirement,
    phase: &EntityHoldPhase,
) -> Option<PauseRequirement> {
    let PauseRequirement::Subgraph { scope } = planned else {
        return None;
    };
    let drained = phase
        .targets()
        .entities()
        .into_iter()
        .collect::<BTreeSet<_>>();
    let closed = phase.relays().iter().collect::<BTreeSet<_>>();
    Some(PauseRequirement::Subgraph {
        scope: QuiesceSubgraph::new(
            scope.domain().clone(),
            scope
                .nodes()
                .iter()
                .filter(|node| drained.contains(&node.coverage.node))
                .cloned(),
            scope
                .gate_boundaries()
                .iter()
                .filter(|gate| closed.contains(&gate.boundary.relay))
                .cloned(),
        ),
    })
}

/// The steps in which a gate drains. Each is asked of every participant once all of them reached the
/// one before.
fn drain_steps(drain: EntityHoldDrain) -> &'static [EntityDrainStep] {
    match drain {
        EntityHoldDrain::RelaysEmptied => &[EntityDrainStep::EmptyRelays],
        // A batch one participant handed on can still be in transit on the next one.
        EntityHoldDrain::RelaysEmptiedEverywhere => {
            &[EntityDrainStep::EmptyRelays, EntityDrainStep::EmptyRelays]
        }
        EntityHoldDrain::HandedOn => &[EntityDrainStep::HandOn],
        EntityHoldDrain::Emptied | EntityHoldDrain::Acknowledged => &[EntityDrainStep::Settle],
        EntityHoldDrain::EmptiedOnceHandedOn => &[EntityDrainStep::HandOn, EntityDrainStep::Settle],
    }
}

/// What a cluster-wide drain covers, for its failure reports, and the nodes whose loss ends it.
#[derive(Clone, Copy)]
struct ClusterDrainScope<'a> {
    relays: &'a [RelayName],
    targets: &'a EntityGateTargets,
    purpose: EntityGatePurpose,
    required_live_nodes: &'a [ClusterNodeName],
}

type EntityDrainAnswer<'a> = (
    &'a ClusterNodeName,
    Result<(), Report<EntityGateControlError>>,
);

fn empty_drain_status() -> EntityDrainStatusEnvelope {
    EntityDrainStatusEnvelope {
        buffered_relay_batches: 0,
        node_work_items: 0,
        outstanding_acks: 0,
        emitter_publishing: Vec::new(),
    }
}

fn entity_drain_timeout(
    domain: &DomainName,
    purpose: EntityGatePurpose,
    forced_node: Option<&ClusterNodeName>,
    pending: &BTreeMap<&ClusterNodeName, watch::Receiver<Option<EntityDrainStatusEnvelope>>>,
) -> Result<(), Report<DomainAlterError>> {
    let sampled = pending
        .iter()
        .find_map(|(node, status)| match status.borrow().as_ref() {
            Some(status) if !status.is_drained() => Some((*node, status.clone())),
            _ => None,
        });
    let (node, status) = match sampled {
        Some(sample) => sample,
        None => {
            let Some(node) = pending.keys().next().copied().or(forced_node) else {
                return Ok(());
            };
            (node, empty_drain_status())
        }
    };
    Err(Report::new(DomainAlterError::EntityQuiesceTimeout {
        domain: domain.clone(),
        operation: purpose.operation_name(),
        pending_node: node.clone(),
        buffered_relay_batches: status.buffered_relay_batches.arch_into(),
        node_work_items: status.node_work_items.arch_into(),
        outstanding_acks: status.outstanding_acks.arch_into(),
        emitter_publishing: emitter_publishing_drain_summary(&status.emitter_publishing),
    }))
}

fn former_owner_unavailable(
    domain: &DomainName,
    purpose: EntityGatePurpose,
    node: &ClusterNodeName,
    source: Option<Report<EntityGateControlError>>,
) -> Report<DomainAlterError> {
    let reason = format!("former owner '{node}' became unavailable during ownership handoff");
    let context = DomainAlterError::EntityGate {
        domain: domain.clone(),
        operation: purpose.operation_name(),
        reason: match &source {
            Some(error) => format!("{reason}: {error}"),
            None => reason,
        },
    };
    match source {
        Some(error) => error.change_context(context),
        None => Report::new(context),
    }
}

fn entity_drain_status_envelope(status: EntityDrainStatus) -> EntityDrainStatusEnvelope {
    EntityDrainStatusEnvelope {
        buffered_relay_batches: status.buffered_relay_batches.arch_into(),
        node_work_items: status.node_work_items.arch_into(),
        outstanding_acks: status.outstanding_acks.arch_into(),
        emitter_publishing: status
            .emitter_publishing
            .into_iter()
            .map(emitter_publishing_drain_status_envelope)
            .collect(),
    }
}

impl ClusterEntityGate {
    pub(in crate::application) const fn purpose(&self) -> EntityGatePurpose {
        self.purpose
    }

    /// Drains the gate as `drain` says from now on: a planned move's hold drains each scope it grows
    /// to as that scope's phase does.
    pub(in crate::application) fn drains_as(&mut self, drain: EntityHoldDrain) {
        self.drain = drain;
    }

    fn new(
        service: &SessionServiceImpl,
        held_for: GateOperation,
        domain: &DomainName,
        purpose: EntityGatePurpose,
        carriers: RecordCarriers,
    ) -> Self {
        let release = match &held_for {
            GateOperation::Coordination(_) => Some(HoldRelease::AtOnce),
            GateOperation::Move(_) => None,
        };
        Self {
            held_for,
            domain: domain.clone(),
            nodes: BTreeSet::new(),
            skipped_lost: BTreeSet::new(),
            purpose,
            release,
            drain: EntityHoldDrain::Emptied,
            carriers,
            background_releases: BTreeSet::new(),
            impact_attempt: None,
            release_owner: Some(service.clone()),
            phases: Vec::new(),
        }
    }

    /// Records a node before sending its engagement request. A response timeout is ambiguous: the
    /// remote node may already own the durable lease, so cleanup must include every attempted node
    /// and rely on idempotent release.
    fn record_attempt(&mut self, node: ClusterNodeName) {
        self.nodes.insert(node);
    }

    fn mark_released(&mut self, node: &ClusterNodeName) {
        self.nodes.remove(node);
    }

    /// Records that the recorded move the gate holds for ended at `revision`, so each participant
    /// may end its hold once it applied that revision and runs the held units where the committed
    /// schedule places them.
    pub(in crate::application) fn settle_at(&mut self, revision: u64) {
        self.release = Some(HoldRelease::SettledAt(revision));
    }

    /// The coordination identity of a gate a coordinator engaged for its own operation.
    pub(in crate::application) fn coordination(&self) -> &CoordinationIdentity {
        self.held_for
            .coordination()
            .verified("only a gate engaged for a coordinator's operation is asked for its identity")
    }

    /// Takes a node that cannot confirm its release off the releases the caller waits for.
    ///
    /// The hold of a planned move has no deadline once its coordinator took it up, so its release is
    /// sent again until the node confirms it. Any other hold ends at its deadline.
    fn leave_to_background(&mut self, node: ClusterNodeName) {
        self.nodes.remove(&node);
        if self.purpose.is_ownership_handoff() {
            self.background_releases.insert(node);
        }
    }

    /// Ends the caller's wait for releases. What it left to the background is sent again there.
    fn finish_releases(&mut self) {
        self.nodes = std::mem::take(&mut self.background_releases);
        self.schedule_remaining_releases();
    }

    pub(in crate::application) fn nodes(&self) -> Vec<ClusterNodeName> {
        self.nodes.iter().cloned().collect()
    }

    /// Non-required participants omitted from the hold because their recorded run was lost or they
    /// left the live set before engaging.
    pub(in crate::application) fn skipped_lost_participants(&self) -> &BTreeSet<ClusterNodeName> {
        &self.skipped_lost
    }

    pub(in crate::application) const fn impact_attempt(&self) -> Option<QuiescenceAttempt> {
        self.impact_attempt
    }

    fn schedule_remaining_releases(&mut self) {
        let Some(owner) = self.release_owner.take() else {
            return;
        };
        let mut nodes = std::mem::take(&mut self.nodes);
        nodes.append(&mut self.background_releases);
        // The holds of a recorded move that may still switch end by the move's record on every
        // participant.
        let Some(release) = self.release else {
            return;
        };
        if nodes.is_empty() {
            return;
        }
        owner.schedule_cluster_entity_gate_release(PendingClusterEntityGateRelease {
            held_for: self.held_for.clone(),
            domain: self.domain.clone(),
            nodes,
            release,
        });
    }
}

impl Drop for ClusterEntityGate {
    fn drop(&mut self) {
        self.schedule_remaining_releases();
    }
}

impl SessionServiceImpl {
    #[cfg(test)]
    pub(in crate::application) fn local_entity_drain_status(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
        step: EntityDrainStep,
    ) -> Result<EntityDrainStatusEnvelope, RemoteOperationFailure> {
        // A drained reading takes the hold of a recorded move up, after which no deadline ends the
        // hold, so only the leadership this node sees leading may read it.
        if purpose.is_ownership_handoff() {
            self.require_leading_move_holder(held_for, domain)?;
        }
        let status = self
            .inner
            .runtime
            .entity_gate_operation_drain_status(held_for, domain, relays, targets, purpose, step)
            .map_err(|error| {
                error
                    .current_context()
                    .as_remote_failure(RemoteOperationSubject::Domain {
                        domain: domain.clone(),
                    })
            })?;
        Ok(entity_drain_status_envelope(status))
    }

    async fn answer_local_entity_drain(
        &self,
        hold: HeldEntityDrain,
        mut observe: impl FnMut(EntityDrainStatusEnvelope),
    ) -> Result<EntityDrainStatusEnvelope, RemoteOperationFailure> {
        self.inner
            .runtime
            .drain_held_entity_gate(
                hold,
                |purpose, held_for, domain| {
                    if purpose.is_ownership_handoff() {
                        self.require_leading_move_holder(held_for, domain)?;
                    }
                    Ok(())
                },
                |status| observe(entity_drain_status_envelope(status)),
            )
            .await
            .map(entity_drain_status_envelope)
    }

    /// Answers the nodes that ask this one to hold an entity while they change it, and to end that
    /// hold.
    pub(in crate::application) fn register_entity_gate_handlers(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let interconnect = &self.inner.interconnect;
        let entity_gate_service = self.clone();
        interconnect
            .register_handler::<RemoteEntityGateRequest, _, _>(move |_context, request| {
                let service = entity_gate_service.clone();
                async move {
                    let subject = RemoteOperationSubject::domain(&request.domain);
                    let deadline = nervix_primitives::time::Instant::now()
                        .checked_add(Duration::from_millis(request.deadline_millis));
                    let result = match deadline {
                        Some(deadline) => {
                            service
                                .engage_requested_entity_gate(
                                    &request,
                                    EntityGateLease {
                                        deadline,
                                        reason: &request.reason,
                                    },
                                )
                                .await
                        }
                        None => Err(RemoteOperationFailure::failed(
                            subject,
                            "entity gate deadline exceeds the monotonic clock",
                        )),
                    };
                    #[cfg(feature = "testing")]
                    if result.is_ok() {
                        service
                            .pause_entity_gate_response_if_armed(&request.domain)
                            .await;
                    }
                    RemoteEntityGateResponse { result }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let entity_gate_release_service = self.clone();
        interconnect
            .register_handler::<RemoteEntityGateReleaseRequest, _, _>(move |_context, request| {
                let service = entity_gate_release_service.clone();
                async move {
                    RemoteEntityGateReleaseResponse {
                        result: service
                            .release_local_entity_gate(
                                &request.operation,
                                &request.domain,
                                request.settled_at,
                            )
                            .await
                            .map_err(|error| {
                                error.current_context().as_remote_failure(
                                    RemoteOperationSubject::domain(&request.domain),
                                )
                            }),
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }

    #[cfg(feature = "testing")]
    pub(in crate::application) async fn pause_entity_gate_response_if_armed(
        &self,
        domain: &DomainName,
    ) {
        self.inner
            .runtime
            .pause_entity_gate_response_if_armed(self.inner.consensus.local_node_id(), domain)
            .await;
    }

    async fn engage_entity_gate_on_node(
        &self,
        node_id: &ClusterNodeName,
        engagement: EntityGateEngagement<'_>,
    ) -> EntityGateEngagementOutcome {
        let EntityGateEngagement {
            held_for,
            domain,
            relays,
            targets,
            purpose,
            deadline,
            reason,
            required_revision: _,
        } = engagement;
        if node_id == self.inner.consensus.local_node_id() {
            return match self
                .inner
                .runtime
                .engage_entity_gate_operation(
                    held_for,
                    domain,
                    relays,
                    targets,
                    purpose,
                    EntityGateLease { deadline, reason },
                )
                .await
            {
                Ok(()) => EntityGateEngagementOutcome::Confirmed,
                Err(error) => EntityGateEngagementOutcome::Rejected(error.to_string()),
            };
        }
        // A broken stream leaves delivery as uncertain as a lost reply: a receiver that admitted
        // the request finishes the engagement itself, and the same request sent again observes that
        // operation. An ownership handoff's engagement is therefore sent again whenever the link to
        // the participant can carry it, until the participant answers, leaves the live set or ends
        // the run the engagement started with, or the gate's deadline passes. Any other engagement
        // goes once.
        let response = if purpose.is_ownership_handoff() {
            let mut sends = self
                .inner
                .interconnect
                .retry::<RemoteEntityGateRequest>(node_id);
            // A later run of the participant never held this gate's engagement.
            if let Some(run) = self.inner.interconnect.peer_run(node_id) {
                sends = sends.to_run(run);
            }
            let engaged =
                sends.until_answered(|| self.send_entity_gate_engagement(node_id, engagement));
            match nervix_primitives::declare_timer!(
                deadline,
                "Bounds an engagement's sends by the entity gate's whole operation ceiling",
                nervix_primitives::time::timeout_at(deadline, engaged)
            )
            .await
            {
                Ok(response) => response,
                Err(_) => Err(Report::new(RequestError::DeadlinePassed {
                    node: node_id.clone(),
                    request:
                        <RemoteEntityGateRequest as nervix_interconnect::InterconnectRequest>::NAME,
                    deadline: nervix_interconnect::ExchangeDeadlineKind::OperationCeiling,
                })),
            }
        } else {
            self.send_entity_gate_engagement(node_id, engagement).await
        };
        let response = match response {
            Ok(response) => response,
            Err(error) if matches!(error.current_context(), RequestError::TargetLeft { .. }) => {
                return EntityGateEngagementOutcome::TargetLeft(error.to_string());
            }
            Err(error) => return EntityGateEngagementOutcome::Uncertain(error.to_string()),
        };
        match response.result {
            Ok(()) => EntityGateEngagementOutcome::Confirmed,
            Err(failure) => EntityGateEngagementOutcome::Rejected(failure.to_string()),
        }
    }

    /// Sends `engagement` to `node_id` once. The participant answers once its gate holds. A
    /// participant that is slow while it lives costs the engagement latency; only its liveness, or
    /// the gate's own deadline, ends the wait.
    async fn send_entity_gate_engagement(
        &self,
        node_id: &ClusterNodeName,
        engagement: EntityGateEngagement<'_>,
    ) -> error_stack::Result<nervix_interconnect::EntityGateResponse, RequestError> {
        let EntityGateEngagement {
            held_for,
            domain,
            relays,
            targets,
            purpose,
            deadline,
            reason,
            required_revision,
        } = engagement;
        let remaining = deadline.saturating_duration_since(nervix_primitives::time::Instant::now());
        let deadline_millis = u64::try_from(remaining.as_millis().max(1)).unwrap_or(u64::MAX);
        #[cfg(feature = "testing")]
        if purpose.is_ownership_handoff()
            && self
                .inner
                .runtime
                .take_handoff_engagement_transport_failure(domain)
        {
            // A stream that broke under the request, over a connection that stays.
            let broken = std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "injected broken interconnect stream",
            );
            return Err(Report::new(nervix_interconnect::TransportError::Io(broken))
                .change_context(RequestError::Transport {
                    node: node_id.clone(),
                    request:
                        <RemoteEntityGateRequest as nervix_interconnect::InterconnectRequest>::NAME,
                    reason: "injected broken interconnect stream".to_string(),
                }));
        }
        #[cfg(feature = "testing")]
        if purpose.is_ownership_handoff()
            && self
                .inner
                .runtime
                .loses_handoff_gate_engagement(self.inner.consensus.local_node_id(), node_id)
        {
            // A link that loses the request delivers nothing, so the engagement waits for its
            // answer until the gate's own deadline.
            nervix_primitives::declare_timer!(
                deadline,
                "A test that loses the request waits until the gate's deadline to return its \
                 refusal",
                sleep_until(deadline)
            )
            .await;
            return Err(Report::new(RequestError::DeadlinePassed {
                node: node_id.clone(),
                request:
                    <RemoteEntityGateRequest as nervix_interconnect::InterconnectRequest>::NAME,
                deadline: nervix_interconnect::ExchangeDeadlineKind::OperationCeiling,
            }));
        }
        #[cfg(feature = "testing")]
        if let Some(broken) = self.inner.runtime.fault_injection().take_link_break(
            node_id,
            crate::fault_injection::LinkBreakRequest::EntityGateEngagement,
        ) {
            self.inner
                .interconnect
                .break_link_on_next_request_for_test::<RemoteEntityGateRequest>(
                    node_id.clone(),
                    broken,
                );
        }
        self.inner
            .interconnect
            .request_by(
                node_id,
                RemoteEntityGateRequest {
                    operation: held_for.clone(),
                    domain: domain.clone(),
                    relays: relays.to_vec(),
                    targets: targets.clone(),
                    purpose,
                    deadline_millis,
                    reason: reason.to_string(),
                    required_revision,
                },
                ExchangeDeadline::OperationCeiling(deadline),
            )
            .await
    }

    /// Whether a drain-status query failed because the interconnect's membership found that its
    /// node left the cluster, the one decision of liveness that ends a peer, rather than for a
    /// reason that leaves the node a participant, such as a broken stream it will retry.
    fn drain_status_target_left(error: &Report<EntityGateControlError>) -> bool {
        matches!(
            error.downcast_ref::<RequestError>(),
            Some(RequestError::TargetLeft { .. })
        )
    }

    async fn ask_entity_drain(
        &self,
        node: &ClusterNodeName,
        request: &EntityDrainRequest,
        mut observe: impl FnMut(EntityDrainStatusEnvelope) + Send,
    ) -> error_stack::Result<EntityDrainStatusEnvelope, EntityGateControlError> {
        tracing::trace!(
            domain = %request.domain, %node, operation = %request.operation, step = ?request.step,
            "entity drain question issued"
        );
        let observe = |status: EntityDrainStatusEnvelope| {
            #[cfg(feature = "testing")]
            if !status.emitter_publishing.is_empty() {
                self.inner
                    .runtime
                    .fault_injection()
                    .record_pending_entity_drain(&request.domain);
            }
            observe(status);
        };
        let answer = if node == self.inner.consensus.local_node_id() {
            match self.inner.runtime.entity_drain(request) {
                Ok(hold) => self.answer_local_entity_drain(hold, observe).await,
                Err(error) => Err(error),
            }
        } else {
            self.inner
                .drain_peers
                .ask(self, node, request.clone(), observe)
                .await
                .change_context(EntityGateControlError::Request {
                    operation: EntityGateControlOperation::EntityDrainStatus,
                    domain: request.domain.clone(),
                    node: node.clone(),
                })?
        };
        answer.map_err(|failure| {
            Report::new(EntityGateControlError::Remote {
                operation: EntityGateControlOperation::EntityDrainStatus,
                failure,
            })
        })
    }

    async fn release_entity_gate_on_node(
        &self,
        node_id: &ClusterNodeName,
        held_for: &GateOperation,
        domain: &DomainName,
        release: HoldRelease,
    ) -> error_stack::Result<(), EntityGateControlError> {
        if node_id == self.inner.consensus.local_node_id() {
            return self
                .release_local_entity_gate(held_for, domain, release.settled_at())
                .await
                .change_context(EntityGateControlError::LocalRelease {
                    domain: domain.clone(),
                });
        }
        #[cfg(feature = "testing")]
        if let Some(broken) = self.inner.runtime.fault_injection().take_link_break(
            node_id,
            crate::fault_injection::LinkBreakRequest::EntityGateRelease,
        ) {
            self.inner
                .interconnect
                .break_link_on_next_request_for_test::<RemoteEntityGateReleaseRequest>(
                    node_id.clone(),
                    broken,
                );
        }
        self.inner
            .interconnect
            .request(
                node_id,
                RemoteEntityGateReleaseRequest {
                    operation: held_for.clone(),
                    domain: domain.clone(),
                    settled_at: release.settled_at(),
                },
            )
            .await
            .change_context(EntityGateControlError::Request {
                operation: EntityGateControlOperation::Release,
                domain: domain.clone(),
                node: node_id.clone(),
            })?
            .result
            .map_err(|failure| {
                Report::new(EntityGateControlError::Remote {
                    operation: EntityGateControlOperation::Release,
                    failure,
                })
            })
    }

    /// Waits for what this node still did with other nodes after its service work had ended: the
    /// drains it asked its peers about, the ends of holds, and the runs of state changes that other
    /// nodes asked it for. Drain support has ended, so each ends at its next await.
    pub(in crate::application) async fn finish_drain_support(&self) {
        self.inner.drain_peers.finish().await;
        self.inner.hold_endings.finish().await;
        self.inner.state_change_runs.finish().await;
    }

    fn schedule_cluster_entity_gate_release(&self, release: PendingClusterEntityGateRelease) {
        let service = self.clone();
        self.inner
            .hold_endings
            .spawn(&self.inner.drain_support_shutdown, async move {
                service.deliver_cluster_entity_gate_release(release).await;
            });
    }

    /// Delivers the release of every hold `pending` names, each node's release on its own.
    async fn deliver_cluster_entity_gate_release(&self, pending: PendingClusterEntityGateRelease) {
        let mut deliveries = FuturesUnordered::new();
        for node in &pending.nodes {
            deliveries.push(self.deliver_entity_gate_release(
                node,
                &pending.held_for,
                &pending.domain,
                pending.release,
            ));
        }
        while deliveries.next().await.is_some() {
            nervix_primitives::task::consume_budget().await;
        }
    }

    /// Delivers the release of the hold `held_for` keeps on `node`. It ends once the node answers,
    /// once committed membership no longer lists it, since a node that left the cluster holds
    /// nothing a release could end, or once this node stops. While the live set does not list the
    /// node, the release waits for it to return.
    async fn deliver_entity_gate_release(
        &self,
        node: &ClusterNodeName,
        held_for: &GateOperation,
        domain: &DomainName,
        release: HoldRelease,
    ) {
        let presence = CommittedMember {
            node,
            transport: &self.inner.interconnect,
            consensus: &self.inner.consensus,
        };
        let owed = owed_request::deliver(&presence, &self.inner.drain_support_shutdown, || {
            self.send_entity_gate_release_round(node, held_for, domain, release)
        })
        .await;
        match owed {
            Owed::Answered(()) | Owed::Stopped => {}
            Owed::MemberLeft =>
            {
                #[cfg(feature = "testing")]
                if release.settled_at().is_some() {
                    self.inner
                        .runtime
                        .fault_injection()
                        .record_ownership_handoff_release(
                            domain,
                            node,
                            crate::OwnershipHandoffReleaseEvent::ParticipantLeft,
                        );
                }
            }
            Owed::Ended(error) => warn!(
                domain = domain.as_str(),
                held_for = %held_for,
                %node,
                error = %format_args!("{error:#}"),
                "an entity gate release ended unconfirmed: every later release meets the same \
                 answer"
            ),
        }
    }

    /// One round of a release's sends: the release goes again whenever the link to `node` can
    /// carry it, until the node answers it or the live set no longer lists it.
    async fn send_entity_gate_release_round(
        &self,
        node: &ClusterNodeName,
        held_for: &GateOperation,
        domain: &DomainName,
        release: HoldRelease,
    ) -> Sent<(), Report<EntityGateControlError>> {
        let released = if node == self.inner.consensus.local_node_id() {
            self.release_entity_gate_on_node(node, held_for, domain, release)
                .await
        } else {
            self.inner
                .interconnect
                .retry::<RemoteEntityGateReleaseRequest>(node)
                .until_answered(|| async {
                    let released = self
                        .release_entity_gate_on_node(node, held_for, domain, release)
                        .await;
                    #[cfg(feature = "testing")]
                    if release.settled_at().is_some()
                        && let Err(error) = &released
                        && error.contains::<RequestError>()
                    {
                        self.inner
                            .runtime
                            .fault_injection()
                            .record_ownership_handoff_release(
                                domain,
                                node,
                                crate::OwnershipHandoffReleaseEvent::RetryUnanswered,
                            );
                    }
                    released
                })
                .await
        };
        match released {
            Ok(()) => Sent::Answered(()),
            Err(error) => {
                if let Some(RetryEnd::MemberLeft) = RetryEnd::of(&error) {
                    debug!(
                        domain = domain.as_str(),
                        held_for = %held_for,
                        %node,
                        error = %format_args!("{error:#}"),
                        "an entity gate release waits for its node to return to the live set"
                    );
                    return Sent::MemberOut;
                }
                Sent::Ended(error)
            }
        }
    }
    /// Engages a hold that closes its relays in `order`: an alteration's, or a planned move's.
    ///
    /// Each phase of the order closes its relays, or suspends its ingestors, and then waits until
    /// its targets have drained before the next one closes more. A node therefore never delivers
    /// what it holds into a relay that already waits for the node. Every phase stays engaged until
    /// the whole hold is, so nothing a phase closed reopens in between, and they all share
    /// `deadline`.
    ///
    /// A move's phases hold only the units it moves, and each freezes the ones it drained, so they
    /// send nothing more into a relay that closes after them. The whole hold, which this returns,
    /// freezes them only once it has drained itself, so it keeps the phases until its caller ends
    /// them with [`Self::end_hold_phases`].
    pub(in crate::application) async fn engage_cluster_entity_gates_in_order(
        &self,
        scope: ClusterEntityGateScope<'_>,
        order: &EntityHoldOrder,
        deadline: nervix_primitives::time::Instant,
        impact: Option<(&TransactionStepImpactRecorder, PauseRequirement)>,
    ) -> Result<ClusterEntityGate, Report<DomainAlterError>> {
        let recorder = impact.as_ref().map(|(recorder, _)| *recorder);
        let mut phases = Vec::with_capacity(order.phases().len());
        for phase in order.phases() {
            nervix_primitives::task::consume_budget().await;
            let phase_impact = match &impact {
                Some((recorder, planned)) => {
                    phase_requirement(planned, phase).map(|requirement| (*recorder, requirement))
                }
                None => None,
            };
            let phase_scope = ClusterEntityGateScope {
                relays: phase.relays(),
                targets: phase.targets(),
                ..scope
            };
            let held = self
                .hold_entity_gate_phase(phase_scope, phase.drain(), deadline, phase_impact)
                .await;
            match held {
                Ok(gate) => phases.push(gate),
                Err(error) => {
                    self.release_entity_gate_phases(phases, recorder).await;
                    return Err(error);
                }
            }
        }
        let mut gate = match self
            .engage_cluster_entity_gates(scope, deadline, impact)
            .await
        {
            Ok(gate) => gate,
            Err(error) => {
                self.release_entity_gate_phases(phases, recorder).await;
                return Err(error);
            }
        };
        gate.drain = order.whole();
        // The whole hold now closes every relay and suspends every ingestor the phases did. Their
        // lifetimes overlap, so ending the phases reopens nothing, and neither does a cancellation.
        gate.phases = phases;
        if scope.purpose.is_ownership_handoff() {
            return Ok(gate);
        }
        if let Err(error) = self.end_hold_phases(&mut gate, recorder).await {
            self.release_cluster_entity_gates_recording(gate, recorder)
                .await;
            return Err(error);
        }
        Ok(gate)
    }

    /// Ends the phases `gate` keeps, one after another, and waits until each participant confirmed
    /// the end. `gate` covers everything they held, so nothing reopens. The phases a failure leaves
    /// stay with it.
    pub(in crate::application) async fn end_hold_phases(
        &self,
        gate: &mut ClusterEntityGate,
        recorder: Option<&TransactionStepImpactRecorder>,
    ) -> Result<(), Report<DomainAlterError>> {
        let mut phases = std::mem::take(&mut gate.phases).into_iter();
        while let Some(phase) = phases.next() {
            nervix_primitives::task::consume_budget().await;
            if let Err(error) = self
                .release_cluster_entity_gates_and_wait_recording(phase, recorder)
                .await
            {
                gate.phases = phases.collect();
                return Err(error.change_context(DomainAlterError::EntityGate {
                    domain: gate.domain.clone(),
                    operation: gate.purpose.operation_name(),
                    reason: "failed to release a drained phase of the hold".to_string(),
                }));
            }
        }
        Ok(())
    }

    /// Engages one phase of a hold and waits until its targets have drained, as `drain` says. A
    /// phase that does not drain is released before its failure is returned.
    async fn hold_entity_gate_phase(
        &self,
        scope: ClusterEntityGateScope<'_>,
        drain: EntityHoldDrain,
        deadline: nervix_primitives::time::Instant,
        impact: Option<(&TransactionStepImpactRecorder, PauseRequirement)>,
    ) -> Result<ClusterEntityGate, Report<DomainAlterError>> {
        let recorder = impact.as_ref().map(|(recorder, _)| *recorder);
        let mut gate = self
            .engage_cluster_entity_gates(scope, deadline, impact)
            .await?;
        gate.drain = drain;
        if let Err(error) = self
            .wait_for_cluster_entity_drain(
                &gate,
                scope.relays,
                scope.targets,
                scope.purpose,
                scope.required_live_nodes,
                deadline,
            )
            .await
        {
            if let (Some(recorder), Some(attempt)) = (recorder, gate.impact_attempt()) {
                recorder.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Quiescence,
                    error.to_string(),
                );
            }
            self.release_cluster_entity_gates_recording(gate, recorder)
                .await;
            return Err(error);
        }
        Ok(gate)
    }

    /// Releases the phases of a hold that did not come to be: an alteration's, or a planned move's.
    async fn release_entity_gate_phases(
        &self,
        phases: impl IntoIterator<Item = ClusterEntityGate>,
        recorder: Option<&TransactionStepImpactRecorder>,
    ) {
        for phase in phases {
            nervix_primitives::task::consume_budget().await;
            self.release_cluster_entity_gates_recording(phase, recorder)
                .await;
        }
    }

    /// The nodes a gate engages, in name order — the available nodes and the coordinator itself,
    /// kept only where `participants` names them — together with any named participant omitted
    /// because its recorded run is already recorded lost.
    async fn entity_gate_selection(
        &self,
        participants: EntityGateParticipants<'_>,
    ) -> (BTreeSet<ClusterNodeName>, BTreeSet<ClusterNodeName>) {
        let topology = self.inner.consensus.schedule_topology();
        let evidence = self.run_evidence().await;
        let runs = super::member_runs::MemberRuns::of(&topology, &evidence);
        let mut nodes = runs.members().cloned().collect::<BTreeSet<_>>();
        nodes.insert(self.inner.consensus.local_node_id().clone());
        let mut skipped_lost = BTreeSet::new();
        if let EntityGateParticipants::AvailableAmong(participants) = participants {
            nodes.retain(|node| participants.contains(node));
            for lost in topology.lost_runs() {
                let node = lost.node_id();
                if participants.contains(node) && !nodes.contains(node) {
                    skipped_lost.insert(node.clone());
                }
            }
        }
        (nodes, skipped_lost)
    }

    /// Engages one gate over the whole of `scope` on every node that takes part, one node after
    /// another in the scope's engagement order.
    pub(in crate::application) async fn engage_cluster_entity_gates(
        &self,
        scope: ClusterEntityGateScope<'_>,
        deadline: nervix_primitives::time::Instant,
        impact: Option<(
            &TransactionStepImpactRecorder,
            nervix_models::PauseRequirement,
        )>,
    ) -> Result<ClusterEntityGate, Report<DomainAlterError>> {
        let ClusterEntityGateScope {
            domain,
            relays,
            targets,
            purpose,
            holder,
            participants,
            required_live_nodes,
            carriers,
            engagement_order,
        } = scope;
        let (selected, skipped_lost) = self.entity_gate_selection(participants).await;
        let nodes = engagement_order.arrange(&selected, relays);
        let held_for = match holder {
            GateHolder::Coordinator => GateOperation::Coordination(
                self.inner
                    .interconnect
                    .next_coordination_identity()
                    .map_err(|error| {
                        Report::new(DomainAlterError::EntityGate {
                            domain: domain.clone(),
                            operation: purpose.operation_name(),
                            reason: format!("failed to allocate coordination identity: {error}"),
                        })
                    })?,
            ),
            GateHolder::Move(step) => GateOperation::Move(step.clone()),
        };
        let mut gate =
            ClusterEntityGate::new(self, held_for.clone(), domain, purpose, carriers.clone());
        gate.skipped_lost.extend(skipped_lost);
        gate.impact_attempt = impact
            .as_ref()
            .map(|(impact, requirement)| impact.request(requirement.clone()));
        #[cfg(feature = "testing")]
        if self
            .inner
            .runtime
            .take_failed_entity_gate_engagement(domain)
        {
            let reason = "injected entity gate rejection before engagement";
            if let (Some((impact, _)), Some(attempt)) = (impact, gate.impact_attempt()) {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Quiescence,
                    reason,
                );
            }
            return Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: purpose.operation_name(),
                reason: reason.to_string(),
            }));
        }
        let reason = engagement_reason(purpose);
        let base_revision = self.inner.consensus.current_runtime_revision().await;
        let required_revision = (base_revision > 0).then_some(base_revision);
        let mut engaged_node = false;
        for node in &nodes {
            nervix_primitives::task::consume_budget().await;
            gate.record_attempt(node.clone());
            let engagement = self
                .engage_entity_gate_on_node(
                    node,
                    EntityGateEngagement {
                        held_for: &held_for,
                        domain,
                        relays,
                        targets,
                        purpose,
                        deadline,
                        reason,
                        required_revision,
                    },
                )
                .await;
            if matches!(engagement, EntityGateEngagementOutcome::TargetLeft(_))
                && !required_live_nodes.contains(node)
            {
                gate.mark_released(node);
                gate.skipped_lost.insert(node.clone());
                continue;
            }
            if !matches!(engagement, EntityGateEngagementOutcome::Confirmed) {
                if let (Some((impact, _)), Some(attempt)) = (impact.as_ref(), gate.impact_attempt())
                {
                    match &engagement {
                        EntityGateEngagementOutcome::Rejected(_) if !engaged_node => impact.fail(
                            attempt,
                            nervix_models::ImpactDiagnosticKind::Quiescence,
                            engagement.message(),
                        ),
                        EntityGateEngagementOutcome::Rejected(_)
                        | EntityGateEngagementOutcome::TargetLeft(_)
                        | EntityGateEngagementOutcome::Uncertain(_) => impact.uncertain(
                            attempt,
                            nervix_models::ImpactDiagnosticKind::Quiescence,
                            engagement.message(),
                        ),
                        EntityGateEngagementOutcome::Confirmed => {}
                    }
                }
                let may_have_engaged = engaged_node
                    || matches!(
                        &engagement,
                        EntityGateEngagementOutcome::Uncertain(_)
                            | EntityGateEngagementOutcome::TargetLeft(_)
                    );
                let error_message = engagement.message().to_string();
                let attempt = gate.impact_attempt();
                let released = self.release_cluster_entity_gates(gate).await;
                if may_have_engaged
                    && released
                    && let (Some((impact, _)), Some(attempt)) = (impact.as_ref(), attempt)
                {
                    impact.release(attempt);
                }
                return Err(Report::new(DomainAlterError::EntityGate {
                    domain: domain.clone(),
                    operation: purpose.operation_name(),
                    reason: format!(
                        "failed to engage entity gates on node '{node}': {error_message}"
                    ),
                }));
            }
            engaged_node = true;
        }
        if let (Some((impact, _)), Some(attempt)) = (impact, gate.impact_attempt()) {
            impact.confirm(attempt);
        }
        Ok(gate)
    }

    /// Extends the hold of a planned move by the move's next phase. Every participant of the phase
    /// is asked to hold the phase's whole scope: a node the hold already holds adds the relays and
    /// units the phase adds, and a node the phase adds engages the hold as it stands with it. The
    /// move's record ends the hold on every node it reached, so a phase that fails releases nothing
    /// of its own.
    pub(in crate::application) async fn extend_cluster_ownership_gate(
        &self,
        gate: &mut ClusterEntityGate,
        scope: ClusterEntityGateScope<'_>,
        deadline: nervix_primitives::time::Instant,
    ) -> Result<(), Report<DomainAlterError>> {
        let ClusterEntityGateScope {
            domain,
            relays,
            targets,
            purpose,
            participants,
            required_live_nodes,
            engagement_order,
            ..
        } = scope;
        let (selected, skipped_lost) = self.entity_gate_selection(participants).await;
        gate.skipped_lost.extend(skipped_lost);
        let nodes = engagement_order.arrange(&selected, relays);
        let held_for = gate.held_for.clone();
        let base_revision = self.inner.consensus.current_runtime_revision().await;
        let required_revision = (base_revision > 0).then_some(base_revision);
        for node in &nodes {
            nervix_primitives::task::consume_budget().await;
            gate.record_attempt(node.clone());
            let engagement = self
                .engage_entity_gate_on_node(
                    node,
                    EntityGateEngagement {
                        held_for: &held_for,
                        domain,
                        relays,
                        targets,
                        purpose,
                        deadline,
                        reason: engagement_reason(purpose),
                        required_revision,
                    },
                )
                .await;
            if matches!(engagement, EntityGateEngagementOutcome::TargetLeft(_))
                && !required_live_nodes.contains(node)
            {
                gate.mark_released(node);
                gate.skipped_lost.insert(node.clone());
                continue;
            }
            if !matches!(engagement, EntityGateEngagementOutcome::Confirmed) {
                return Err(Report::new(DomainAlterError::EntityGate {
                    domain: domain.clone(),
                    operation: purpose.operation_name(),
                    reason: format!(
                        "failed to extend the ownership-handoff hold on node '{node}': {}",
                        engagement.message()
                    ),
                }));
            }
            gate.skipped_lost.remove(node);
        }
        Ok(())
    }

    /// Waits until `gate` has drained, which freezes what a planned move takes. It takes every
    /// participant through the steps of the drain, each once all of them reached the one before, and
    /// all of them within `deadline`.
    ///
    /// An ingestor's part is drained once its records are finished, and another node can hold them.
    /// While a participant's newest reading shows it waiting for acknowledgements, every node the
    /// gate's record carriers name therefore keeps delivering what it holds of them. Each step ends
    /// with the participants' answers alone.
    pub(in crate::application) async fn wait_for_cluster_entity_drain(
        &self,
        gate: &ClusterEntityGate,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
        required_live_nodes: &[ClusterNodeName],
        deadline: nervix_primitives::time::Instant,
    ) -> Result<(), Report<DomainAlterError>> {
        let scope = ClusterDrainScope {
            relays,
            targets,
            purpose,
            required_live_nodes,
        };
        for step in drain_steps(gate.drain) {
            nervix_primitives::task::consume_budget().await;
            self.reach_cluster_entity_drain_step(gate, *step, scope, deadline)
                .await?;
        }
        Ok(())
    }

    /// Asks every participant of `gate` at once to reach `step` of its drain, and waits for them.
    async fn reach_cluster_entity_drain_step(
        &self,
        gate: &ClusterEntityGate,
        step: EntityDrainStep,
        scope: ClusterDrainScope<'_>,
        deadline: nervix_primitives::time::Instant,
    ) -> Result<(), Report<DomainAlterError>> {
        let ClusterDrainScope {
            relays,
            targets,
            purpose,
            required_live_nodes,
        } = scope;
        let domain = &gate.domain;
        #[cfg(feature = "testing")]
        let observed = nervix_primitives::sync::Notify::new();
        #[cfg(feature = "testing")]
        let observed = &observed;
        let coordination = self
            .inner
            .interconnect
            .next_coordination_identity()
            .map_err(|error| {
                Report::new(DomainAlterError::EntityGate {
                    domain: domain.clone(),
                    operation: purpose.operation_name(),
                    reason: format!("failed to allocate coordination identity: {error}"),
                })
            })?;
        let request = EntityDrainRequest {
            coordination,
            operation: gate.held_for.clone(),
            domain: domain.clone(),
            step,
        };
        let request = &request;
        let (waiting, waiting_participants) = watch::channel(WaitingParticipants::new());
        let waiting = &waiting;
        let mut pending = BTreeMap::new();
        let mut questions = FuturesUnordered::<BoxFuture<'_, EntityDrainAnswer<'_>>>::new();
        #[cfg(feature = "testing")]
        let mut force_timeout = false;
        #[cfg(not(feature = "testing"))]
        let _ = (relays, targets);
        for node in &gate.nodes {
            let (progress, last_status) = watch::channel(None);
            pending.insert(node, last_status);
            questions.push(Box::pin(async move {
                let answer = self
                    .ask_entity_drain(node, request, |status| {
                        waiting.send_if_modified(|participants| {
                            if status.outstanding_acks > 0 {
                                participants.insert(node.clone())
                            } else {
                                participants.remove(node)
                            }
                        });
                        progress.send_replace(Some(status));
                        #[cfg(feature = "testing")]
                        observed.notify_waiters();
                    })
                    .await;
                waiting.send_if_modified(|participants| participants.remove(node));
                #[cfg(feature = "testing")]
                if progress.borrow().is_none() {
                    progress.send_replace(Some(empty_drain_status()));
                    observed.notify_waiters();
                }
                (node, answer.map(|_| ()))
            }));
        }
        let ceiling = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the entity gate's whole operation ceiling",
            sleep_until(deadline)
        );
        tokio::pin!(ceiling);
        // The watch of the required former owners reads membership through this node's gossip
        // state, as the read after the last answer below does. A released gossip state goes to the
        // first task waiting for it, so the watch lives in this block only: it is dropped before
        // that read, together with any wait for the state it was in, and the state can never be
        // granted to a wait that nothing polls any more, which would keep that read, and every
        // other reader of this node's gossip, waiting for good.
        {
            let required_owner_lost =
                self.wait_for_drain_participant_loss(domain, purpose, required_live_nodes);
            tokio::pin!(required_owner_lost);
            let delivering =
                self.deliver_unfinished_records(domain, &gate.carriers, waiting_participants);
            tokio::pin!(delivering);
            loop {
                nervix_primitives::task::consume_budget().await;
                #[cfg(feature = "testing")]
                let test_observation = {
                    let armed = self
                        .inner
                        .runtime
                        .fault_injection()
                        .entity_drain_timeout_armed()
                        .notified();
                    let progress = observed.notified();
                    if !force_timeout {
                        force_timeout = self
                            .forced_entity_drain_timeout(domain, purpose, relays, targets)
                            .await;
                    }
                    if force_timeout && pending.values().all(|status| status.borrow().is_some()) {
                        return entity_drain_timeout(domain, purpose, gate.nodes.first(), &pending);
                    }
                    async move {
                        nervix_primitives::select! {
                            () = armed => {}
                            () = progress => {}
                        }
                    }
                };
                #[cfg(not(feature = "testing"))]
                let test_observation = std::future::pending::<()>();
                if pending.is_empty() {
                    break;
                }
                nervix_primitives::select! {
                    biased;
                    () = &mut ceiling => {
                        return entity_drain_timeout(domain, purpose, None, &pending);
                    }
                    error = &mut required_owner_lost => {
                        return Err(error);
                    }
                    never = &mut delivering => match never {},
                    () = test_observation => {}
                    Some((node, answer)) = questions.next(), if !questions.is_empty() => {
                        match answer {
                            Ok(_) => {
                                pending.remove(node);
                            }
                            Err(error) if required_live_nodes.contains(node) => {
                                return Err(former_owner_unavailable(domain, purpose, node, Some(error)));
                            }
                            Err(error) if Self::drain_status_target_left(&error) => {
                                pending.remove(node);
                            }
                            Err(error) => {
                                warn!(
                                    domain = domain.as_str(),
                                    %node, error = %format_args!("{error:#}"),
                                    "the entity drain ended without an answer"
                                );
                                questions.push(Box::pin(async move {
                                    self.inner.interconnect.target_left(node).await;
                                    (node, Ok(()))
                                }));
                            }
                        }
                    }
                }
            }
        }
        if let Some(node) = self
            .unavailable_drain_participant(required_live_nodes)
            .await
        {
            return Err(former_owner_unavailable(domain, purpose, node, None));
        }
        Ok(())
    }

    async fn unavailable_drain_participant<'a>(
        &self,
        required: &'a [ClusterNodeName],
    ) -> Option<&'a ClusterNodeName> {
        if required.is_empty() {
            return None;
        }
        let live = self.available_node_ids().await;
        required.iter().find(|node| !live.contains(node))
    }

    async fn wait_for_drain_participant_loss(
        &self,
        domain: &DomainName,
        purpose: EntityGatePurpose,
        required: &[ClusterNodeName],
    ) -> Report<DomainAlterError> {
        if required.is_empty() {
            return std::future::pending().await;
        }
        let mut topology = self.inner.consensus.subscribe_topology();
        let mut availability = self.inner.cluster.subscribe_state_changes().await;
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(node) = self.unavailable_drain_participant(required).await {
                return former_owner_unavailable(domain, purpose, node, None);
            }
            nervix_primitives::select! {
                () = availability.wait_for_change_or_next_unavailability() => {}
                changed = topology.changed() => {
                    if !changed {
                        return Report::new(DomainAlterError::EntityGate {
                            domain: domain.clone(),
                            operation: purpose.operation_name(),
                            reason: "cluster membership observation ended during ownership handoff".to_owned(),
                        });
                    }
                }
            }
        }
    }

    /// Whether a scenario forced the entity drain this coordinator observes in `domain` to time
    /// out. A forced timeout keeps refusing the drain it refused while the durable execution that
    /// owns the domain's mutation observes it again, which every run of one pending operation
    /// does, so the domain's lease is read only while a forced timeout waits for or refuses a
    /// drain there.
    #[cfg(feature = "testing")]
    async fn forced_entity_drain_timeout(
        &self,
        domain: &DomainName,
        purpose: EntityGatePurpose,
        relays: &[RelayName],
        targets: &EntityGateTargets,
    ) -> bool {
        let faults = self.inner.runtime.fault_injection();
        if !faults.entity_drain_timeout_is_forced(domain) {
            return false;
        }
        let lease = self.inner.consensus.current_domain_mutation(domain).await;
        let drain = crate::fault_injection::ObservedEntityDrain {
            owner: lease
                .as_ref()
                .map(nervix_consensus::DomainMutationLease::owner),
            purpose,
            relays,
            affected_entities: &targets.entities(),
        };
        faults.take_forced_entity_drain_timeout(domain, &drain)
    }

    pub(in crate::application) async fn release_cluster_entity_gates(
        &self,
        mut gate: ClusterEntityGate,
    ) -> bool {
        let domain = gate.domain.clone();
        let Some(release) = gate.release else {
            debug!(
                domain = domain.as_str(),
                held_for = %gate.held_for,
                "the holds of a recorded move end by the move's record"
            );
            gate.schedule_remaining_releases();
            return false;
        };
        for node in gate.nodes.clone() {
            nervix_primitives::task::consume_budget().await;
            match self
                .release_entity_gate_on_node(&node, &gate.held_for, &domain, release)
                .await
            {
                Ok(()) => gate.mark_released(&node),
                Err(error) => {
                    warn!(
                        domain = domain.as_str(),
                        %node, error = %format_args!("{error:#}"), "failed to release entity gates; scheduling retry"
                    );
                    self.broadcast_error(format!(
                        "failed to release entity gates on node '{node}' in domain '{}': {error}; \
                         release will retry in the background",
                        domain.as_str()
                    ));
                }
            }
        }
        let released = gate.nodes.is_empty();
        gate.schedule_remaining_releases();
        released
    }

    /// Releases `gate` with the phases it still keeps, and answers whether every participant
    /// confirmed the end of the hold itself.
    pub(in crate::application) async fn release_cluster_entity_gates_recording(
        &self,
        mut gate: ClusterEntityGate,
        impact: Option<&TransactionStepImpactRecorder>,
    ) -> bool {
        let phases = std::mem::take(&mut gate.phases);
        Box::pin(self.release_entity_gate_phases(phases, impact)).await;
        let attempt = gate.impact_attempt();
        let released = self.release_cluster_entity_gates(gate).await;
        if released && let (Some(impact), Some(attempt)) = (impact, attempt) {
            impact.release(attempt);
        } else if !released && let (Some(impact), Some(attempt)) = (impact, attempt) {
            impact.uncertain(
                attempt,
                nervix_models::ImpactDiagnosticKind::Recovery,
                "entity gate release remains pending until the node confirms it or its hold ends",
            );
        }
        released
    }

    pub(in crate::application) async fn release_cluster_entity_gates_and_wait(
        &self,
        mut gate: ClusterEntityGate,
    ) -> error_stack::Result<bool, EntityGateControlError> {
        let Some(release) = gate.release else {
            return Err(Report::new(EntityGateControlError::EndsByRecord {
                domain: gate.domain.clone(),
            }));
        };
        let local = self.inner.consensus.local_node_id().clone();
        let held_for = gate.held_for.clone();
        let domain = gate.domain.clone();
        // Subscribed before availability is read, so a node that becomes unavailable after the read
        // wakes the wait for its release.
        let mut availability = self.inner.cluster.subscribe_state_changes().await;
        let available = self
            .available_node_ids()
            .await
            .into_iter()
            .collect::<BTreeSet<_>>();
        let mut every_release_confirmed = true;
        let mut withdrawals = BTreeMap::new();
        let mut releases = FuturesUnordered::new();
        for node in gate.nodes.clone() {
            nervix_primitives::task::consume_budget().await;
            if node != local && !available.contains(&node) {
                every_release_confirmed = false;
                gate.leave_to_background(node);
                continue;
            }
            let withdrawn = CancellationToken::new();
            withdrawals.insert(node.clone(), withdrawn.clone());
            releases.push(self.release_while_awaited(node, &held_for, &domain, release, withdrawn));
        }
        while !releases.is_empty() {
            nervix_primitives::task::consume_budget().await;
            let released = nervix_primitives::select! {
                biased;
                _ = self.inner.drain_support_shutdown.cancelled() => {
                    return Err(Report::new(EntityGateControlError::ReleaseInterrupted {
                        domain: domain.clone(),
                    }));
                }
                Some(released) = releases.next() => Some(released),
                () = availability.wait_for_change_or_next_unavailability() => None,
            };
            let Some(AwaitedRelease { node, outcome }) = released else {
                // A node that became unavailable can no longer confirm its release while the caller
                // waits; what the caller no longer waits for is sent again in the background.
                let available = self
                    .available_node_ids()
                    .await
                    .into_iter()
                    .collect::<BTreeSet<_>>();
                for (node, withdrawn) in &withdrawals {
                    if *node != local && !available.contains(node) {
                        withdrawn.cancel();
                    }
                }
                continue;
            };
            withdrawals.remove(&node);
            match outcome {
                AwaitedOutcome::Confirmed => gate.mark_released(&node),
                AwaitedOutcome::Unavailable => {
                    every_release_confirmed = false;
                    gate.leave_to_background(node);
                }
                AwaitedOutcome::Refused(error) => {
                    warn!(
                        domain = domain.as_str(),
                        held_for = %held_for,
                        %node,
                        error = %format_args!("{error:#}"),
                        "an entity gate release ended unconfirmed: every later release meets the \
                         same answer"
                    );
                    every_release_confirmed = false;
                    gate.mark_released(&node);
                }
                AwaitedOutcome::Interrupted => {
                    return Err(Report::new(EntityGateControlError::ReleaseInterrupted {
                        domain: domain.clone(),
                    }));
                }
            }
        }
        gate.finish_releases();
        Ok(every_release_confirmed)
    }

    /// Releases the hold of `held_for` on `node` while the caller waits for it: the release goes
    /// again whenever the link to `node` can carry it, until the node answers, the live set no
    /// longer lists it, or `withdrawn` is cancelled because the node became unavailable.
    async fn release_while_awaited(
        &self,
        node: ClusterNodeName,
        held_for: &GateOperation,
        domain: &DomainName,
        release: HoldRelease,
        withdrawn: CancellationToken,
    ) -> AwaitedRelease {
        let sends = async {
            if node == *self.inner.consensus.local_node_id() {
                return self
                    .release_entity_gate_on_node(&node, held_for, domain, release)
                    .await;
            }
            self.inner
                .interconnect
                .retry::<RemoteEntityGateReleaseRequest>(&node)
                .until_answered(|| {
                    self.release_entity_gate_on_node(&node, held_for, domain, release)
                })
                .await
        };
        let outcome = nervix_primitives::select! {
            biased;
            _ = withdrawn.cancelled() => AwaitedOutcome::Unavailable,
            released = sends => match released {
                Ok(()) => AwaitedOutcome::Confirmed,
                Err(error) => match RetryEnd::of(&error) {
                    Some(RetryEnd::MemberLeft) => AwaitedOutcome::Unavailable,
                    Some(RetryEnd::TransportStopped) => AwaitedOutcome::Interrupted,
                    Some(_) | None => AwaitedOutcome::Refused(error),
                },
            },
        };
        AwaitedRelease { node, outcome }
    }

    pub(in crate::application) async fn release_cluster_entity_gates_and_wait_recording(
        &self,
        gate: ClusterEntityGate,
        impact: Option<&TransactionStepImpactRecorder>,
    ) -> error_stack::Result<(), EntityGateControlError> {
        let attempt = gate.impact_attempt();
        match self.release_cluster_entity_gates_and_wait(gate).await {
            Ok(every_release_confirmed) => {
                if let (Some(impact), Some(attempt)) = (impact, attempt) {
                    if every_release_confirmed {
                        impact.release(attempt);
                    } else {
                        impact.uncertain(
                            attempt,
                            nervix_models::ImpactDiagnosticKind::Recovery,
                            "an unavailable node could not confirm entity gate release; its hold \
                             ends on its own or once the node confirms the release",
                        );
                    }
                }
                Ok(())
            }
            Err(error) => {
                if let (Some(impact), Some(attempt)) = (impact, attempt) {
                    impact.fail(
                        attempt,
                        nervix_models::ImpactDiagnosticKind::Recovery,
                        format!("{error:#}"),
                    );
                }
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nervix_models::ModelKind;

    use super::{
        super::test_fixtures::{TestService, build_test_service},
        *,
    };

    /// A step of a recorded move under the leadership the test service sees leading: its own.
    fn leading_move_step(service: &SessionServiceImpl) -> MoveStep {
        use meticulous::OptionExt as _;

        let tenure = service
            .inner
            .consensus
            .current_leader_tenure()
            .assured("the test service leads its one-node cluster");
        MoveStep {
            id: nervix_models::MoveId::from_u128(1),
            leader: tenure.leader_id().clone(),
            term: tenure.term(),
            recorded_at: 0,
        }
    }

    #[test]
    fn the_drain_summary_names_the_instance_of_an_emitter_that_runs_several() {
        use super::super::test_fixtures::named;

        let status = |unit, state, pending_messages| EmitterPublishingDrainStatusEnvelope {
            emitter: named("orders_out"),
            unit,
            state,
            pending_messages,
            retry_backoff_millis: None,
            retry_wait_millis: None,
        };
        let summary = emitter_publishing_drain_summary(&[
            status(
                nervix_models::Unit::SINGLE,
                EmitterPublishingDrainStateEnvelope::AwaitingConfirmation,
                3,
            ),
            status(
                nervix_models::Unit::FIRST_INSTANCE,
                EmitterPublishingDrainStateEnvelope::RetryingCommit,
                2,
            ),
        ]);
        assert_eq!(
            summary,
            format!(
                ", publishing=[orders_out:{}(pending=3), orders_out instance 0:{}(pending=2)]",
                EmitterPublishingDrainStateEnvelope::AwaitingConfirmation.as_str(),
                EmitterPublishingDrainStateEnvelope::RetryingCommit.as_str(),
            )
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn unavailable_gate_participants_preserve_request_context() {
        use super::super::test_fixtures::named;

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("accounts");
        let peer: ClusterNodeName = named("departed_peer");
        // Membership lists this node alone: the participant left the cluster, so every exchange
        // with it ends, whether or not it names a ceiling.
        super::super::test_fixtures::publish_membership_of_this_node_alone(&service);
        let question = service
            .inner
            .interconnect
            .next_coordination_identity()
            .expect("the test transport has coordination capacity");
        let coordination = GateOperation::Coordination(question.clone());
        let error = service
            .ask_entity_drain(
                &peer,
                &EntityDrainRequest {
                    coordination: question,
                    operation: coordination.clone(),
                    domain: domain.clone(),
                    step: EntityDrainStep::Settle,
                },
                |_| {},
            )
            .await
            .expect_err("the participant cannot answer entity drain status");
        assert!(matches!(
            error.current_context(),
            EntityGateControlError::Request {
                operation: EntityGateControlOperation::EntityDrainStatus,
                ..
            }
        ));
        assert!(error.contains::<nervix_interconnect::RequestError>());
        let error = service
            .release_entity_gate_on_node(&peer, &coordination, &domain, HoldRelease::AtOnce)
            .await
            .expect_err("the participant cannot acknowledge the release");
        assert!(matches!(
            error.current_context(),
            EntityGateControlError::Request {
                operation: EntityGateControlOperation::Release,
                ..
            }
        ));
        assert!(error.contains::<nervix_interconnect::RequestError>());
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("the test database is removed");
    }

    #[nervix_primitives::test]
    async fn gate_release_rejects_the_wrong_domain_without_losing_the_runtime_cause() {
        use super::super::test_fixtures::named;

        fn assert_preserved_context<C: std::error::Error + Send + Sync + 'static>(
            error: &Report<EntityGateControlError>,
            _source: &Report<C>,
        ) {
            assert!(error.contains::<C>());
        }

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("accounts");
        let wrong_domain: DomainName = named("payments");
        let local = service.inner.consensus.local_node_id();
        let identity = service
            .inner
            .interconnect
            .next_coordination_identity()
            .expect("the test transport has coordination capacity");
        let coordination = GateOperation::Coordination(identity.clone());
        let question = EntityDrainRequest {
            coordination: identity.clone(),
            operation: coordination.clone(),
            domain: domain.clone(),
            step: EntityDrainStep::Settle,
        };
        let error = service
            .ask_entity_drain(local, &question, |_| {})
            .await
            .expect_err("the operation has not engaged a gate");
        assert!(matches!(
            error.current_context(),
            EntityGateControlError::Remote {
                operation: EntityGateControlOperation::EntityDrainStatus,
                ..
            }
        ));
        service
            .inner
            .runtime
            .engage_entity_gate_operation(
                &coordination,
                &domain,
                &[],
                &nervix_models::EntityGateTargets::Entities(Vec::new()),
                EntityGatePurpose::ModelAlteration,
                EntityGateLease {
                    deadline: nervix_primitives::time::Instant::now() + Duration::from_secs(30),
                    reason: "typed gate release test",
                },
            )
            .await
            .expect("the empty gate scope engages");
        service
            .ask_entity_drain(local, &question, |_| {})
            .await
            .expect("the engaged scope can be observed");
        let error = service
            .release_entity_gate_on_node(local, &coordination, &wrong_domain, HoldRelease::AtOnce)
            .await
            .expect_err("a release must name the held domain");
        assert!(
            matches!(error.current_context(), EntityGateControlError::LocalRelease { domain: actual } if actual == &wrong_domain)
        );
        let source = service
            .inner
            .runtime
            .release_entity_gate_operation(&coordination, &wrong_domain)
            .await
            .expect_err("the runtime independently rejects the mismatched domain");
        assert_preserved_context(&error, &source);
        assert!(
            service
                .inner
                .runtime
                .entity_gate_operation_is_held(&coordination)
        );
        let mut gate = ClusterEntityGate::new(
            &service,
            coordination.clone(),
            &domain,
            EntityGatePurpose::ModelAlteration,
            RecordCarriers::default(),
        );
        gate.record_attempt(local.clone());
        service
            .release_cluster_entity_gates_and_wait_recording(gate, None)
            .await
            .expect("the matching domain can release the gate");
        assert!(
            !service
                .inner
                .runtime
                .entity_gate_operation_is_held(&coordination)
        );
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("the test database is removed");
    }

    #[nervix_primitives::test]
    async fn dropping_cluster_gate_owners_releases_overlapping_local_holds() {
        use meticulous::ResultExt as _;

        use super::super::test_fixtures::named;

        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("default");
        let ingestor = nervix_models::NodeRef::new(
            ModelKind::Ingestor,
            named::<nervix_models::ModelName>("orders_in"),
        );
        let relay: RelayName = named("orders");
        let mut coordinations = Vec::new();
        let mut gates = Vec::new();
        for relays in [vec![], vec![relay]] {
            let coordination = GateOperation::Coordination(
                service
                    .inner
                    .interconnect
                    .next_coordination_identity()
                    .assured("the test interconnect has coordination capacity"),
            );
            service
                .inner
                .runtime
                .engage_entity_gate_operation(
                    &coordination,
                    &domain,
                    &relays,
                    &nervix_models::EntityGateTargets::Entities(
                        (std::slice::from_ref(&ingestor)).to_vec(),
                    ),
                    EntityGatePurpose::ModelAlteration,
                    EntityGateLease {
                        deadline: nervix_primitives::time::Instant::now() + Duration::from_secs(30),
                        reason: "canceled coordinator with overlapping intake and full holds",
                    },
                )
                .await
                .assured("the passive participant owns each exact gate scope");
            assert!(
                service
                    .inner
                    .runtime
                    .entity_gate_operation_is_held(&coordination)
            );
            let mut gate = ClusterEntityGate::new(
                &service,
                coordination.clone(),
                &domain,
                EntityGatePurpose::ModelAlteration,
                RecordCarriers::default(),
            );
            gate.record_attempt(service.inner.consensus.local_node_id().clone());
            gates.push(gate);
            coordinations.push(coordination);
        }
        assert_ne!(coordinations[0], coordinations[1]);
        drop(gates);

        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            while coordinations.iter().any(|coordination| {
                service
                    .inner
                    .runtime
                    .entity_gate_operation_is_held(coordination)
            }) {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .assured("canceling the coordinator releases both exact overlapping holds");

        service.inner.drain_support_shutdown.cancel();
        service.inner.service_tasks.stop();
        service.inner.service_tasks.wait_stopped().await;
        service.inner.hold_endings.finish().await;
        std::fs::remove_dir_all(path).assured("the test database is removed after cleanup");
    }

    /// The leader stops while it coordinates a change, which ends the change and drops its gate.
    /// Records the hold keeps back wait on every node that holds it, and the leader's own save can
    /// wait for some of them, so the hold ends although the node runs no service work any more.
    #[nervix_primitives::test]
    async fn a_gate_dropped_once_service_work_has_ended_still_releases_its_hold() {
        use meticulous::ResultExt as _;

        use super::super::test_fixtures::named;

        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("default");
        let ingestor = nervix_models::NodeRef::new(
            ModelKind::Ingestor,
            named::<nervix_models::ModelName>("orders_in"),
        );
        let coordination = service
            .inner
            .interconnect
            .next_coordination_identity()
            .assured("the test interconnect has coordination capacity");
        let held_for = GateOperation::Coordination(coordination);
        service
            .inner
            .runtime
            .engage_entity_gate_operation(
                &held_for,
                &domain,
                &[],
                &EntityGateTargets::Entities(vec![ingestor]),
                EntityGatePurpose::ModelAlteration,
                EntityGateLease {
                    deadline: nervix_primitives::time::Instant::now() + Duration::from_secs(30),
                    reason: "a change whose coordinator stops",
                },
            )
            .await
            .assured("this node holds the change it coordinates");
        let mut gate = ClusterEntityGate::new(
            &service,
            held_for.clone(),
            &domain,
            EntityGatePurpose::ModelAlteration,
            RecordCarriers::default(),
        );
        gate.record_attempt(service.inner.consensus.local_node_id().clone());

        service.inner.service_tasks.stop();
        service.inner.service_tasks.wait_stopped().await;
        drop(gate);

        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            while service
                .inner
                .runtime
                .entity_gate_operation_is_held(&held_for)
            {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .assured("a stopping coordinator still releases the hold of the change it gave up");

        service.inner.drain_support_shutdown.cancel();
        service.inner.hold_endings.finish().await;
        std::fs::remove_dir_all(path).assured("the test database is removed after cleanup");
    }

    #[nervix_primitives::test]
    async fn a_gate_that_names_its_participants_asks_no_other_node_to_hold_it() {
        use meticulous::ResultExt as _;

        use super::super::test_fixtures::named;

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("default");
        let coordinator = service.inner.consensus.local_node_id().clone();
        let unavailable_peer: ClusterNodeName = named("unavailable_peer");
        let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(30);

        // The coordinator is not a participant, and the participant it names is not available.
        let elsewhere = BTreeSet::from([unavailable_peer.clone()]);
        let gate = service
            .engage_cluster_entity_gates(
                ClusterEntityGateScope {
                    domain: &domain,
                    relays: &[],
                    targets: &EntityGateTargets::default(),
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    holder: GateHolder::Coordinator,
                    participants: EntityGateParticipants::AvailableAmong(&elsewhere),
                    required_live_nodes: &[],
                    carriers: &RecordCarriers::default(),
                    engagement_order: &EntityGateEngagementOrder::default(),
                },
                deadline,
                None,
            )
            .await
            .assured("a gate with no available participant engages nothing that can refuse it");
        assert!(gate.nodes().is_empty());
        assert!(
            !service
                .inner
                .runtime
                .entity_gate_operation_is_held(&gate.held_for)
        );

        let coordinator_and_elsewhere = BTreeSet::from([coordinator.clone(), unavailable_peer]);
        let gate = service
            .engage_cluster_entity_gates(
                ClusterEntityGateScope {
                    domain: &domain,
                    relays: &[],
                    targets: &EntityGateTargets::default(),
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    holder: GateHolder::Coordinator,
                    participants: EntityGateParticipants::AvailableAmong(
                        &coordinator_and_elsewhere,
                    ),
                    required_live_nodes: &[],
                    carriers: &RecordCarriers::default(),
                    engagement_order: &EntityGateEngagementOrder::default(),
                },
                deadline,
                None,
            )
            .await
            .assured("the coordinator engages the empty scope on itself");
        assert_eq!(gate.nodes(), vec![coordinator]);
        assert!(
            service
                .inner
                .runtime
                .entity_gate_operation_is_held(&gate.held_for)
        );
        service
            .release_cluster_entity_gates_and_wait_recording(gate, None)
            .await
            .assured("the coordinator releases the gate it holds on itself");

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).assured("the test database is removed after the test");
    }

    /// A participant that left the cluster while the hold drained, as a peer that stops and leaves
    /// during a whole-cluster stop does, is not waited for until the gate's deadline: the gate is
    /// drained once every node that stays a member is.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_gated_participant_that_left_the_cluster_is_not_waited_for() {
        use meticulous::ResultExt as _;

        use super::super::test_fixtures::named;

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("default");
        let coordinator = service.inner.consensus.local_node_id().clone();
        let departed_peer: ClusterNodeName = named("departed_peer");
        let started = nervix_primitives::time::Instant::now();
        let deadline = started + Duration::from_secs(30);

        // The hold of an ownership handoff is kept for a step of a recorded move, from the
        // leadership the participants see leading: the test service's own.
        let step = leading_move_step(&service);
        let only_the_coordinator = BTreeSet::from([coordinator.clone()]);
        let mut gate = service
            .engage_cluster_entity_gates(
                ClusterEntityGateScope {
                    domain: &domain,
                    relays: &[],
                    targets: &EntityGateTargets::default(),
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    holder: GateHolder::Move(&step),
                    participants: EntityGateParticipants::AvailableAmong(&only_the_coordinator),
                    required_live_nodes: &[],
                    carriers: &RecordCarriers::default(),
                    engagement_order: &EntityGateEngagementOrder::default(),
                },
                deadline,
                None,
            )
            .await
            .assured("the coordinator engages the empty scope on itself");
        // The peer was engaged while it was a member, and then left: membership now lists the
        // coordinator alone, so every exchange with the peer ends as one with a node that left.
        gate.nodes.insert(departed_peer.clone());
        super::super::test_fixtures::publish_membership_of_this_node_alone(&service);

        service
            .wait_for_cluster_entity_drain(
                &gate,
                &[],
                &EntityGateTargets::default(),
                EntityGatePurpose::OwnershipHandoff,
                std::slice::from_ref(&coordinator),
                deadline,
            )
            .await
            .assured("a gate whose only other participant left is drained once the rest is");
        assert!(
            nervix_primitives::time::Instant::now() < deadline,
            "the drain waited out the gate's deadline for a participant that left"
        );

        // The departed peer's hold ended with it; the coordinator releases its own, which the
        // revision it already applied settles.
        gate.nodes.remove(&departed_peer);
        gate.settle_at(service.inner.consensus.current_runtime_revision().await);
        service
            .release_cluster_entity_gates_and_wait_recording(gate, None)
            .await
            .assured("the coordinator releases the gate it holds on itself");

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).assured("the test database is removed after the test");
    }

    /// Engaging a peer that already left the cluster reports `TargetLeft` rather than an uncertain
    /// transport failure, so an engagement whose scope does not require that peer drops it cleanly.
    #[nervix_primitives::test(start_paused = true)]
    async fn engaging_a_departed_peer_reports_target_left() {
        use meticulous::ResultExt as _;

        use super::super::test_fixtures::named;

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("default");
        let departed_peer: ClusterNodeName = named("departed_peer");
        let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(30);
        let step = leading_move_step(&service);
        let held_for = GateOperation::Move(step);
        let targets = EntityGateTargets::default();
        super::super::test_fixtures::publish_membership_of_this_node_alone(&service);

        let outcome = service
            .engage_entity_gate_on_node(
                &departed_peer,
                EntityGateEngagement {
                    held_for: &held_for,
                    domain: &domain,
                    relays: &[],
                    targets: &targets,
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    deadline,
                    reason: "test",
                    required_revision: None,
                },
            )
            .await;
        assert!(
            matches!(outcome, EntityGateEngagementOutcome::TargetLeft(_)),
            "a peer absent from interconnect membership must report TargetLeft, got: {}",
            outcome.message()
        );

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).assured("the test database is removed after the test");
    }

    /// The drain of a gate watches its required former owners through this node's gossip state,
    /// and reads that state once more when the last participant has answered. Another task can
    /// hold the state at that moment, as a gossip round or a status read briefly does, while the
    /// watch already waits for it. The drain ends as soon as the state is free again, and it leaves
    /// the state free: the state granted to the watch's wait, which the drain no longer polls, must
    /// not stay taken and keep the drain's own read, and every other reader of this node's gossip,
    /// waiting for good.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_drain_whose_last_answer_arrives_while_gossip_is_held_ends_once_it_is_free() {
        use meticulous::ResultExt as _;

        use super::super::test_fixtures::named;

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("default");
        let coordinator = service.inner.consensus.local_node_id().clone();
        let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(30);

        // The hold of an ownership handoff is kept for a step of a recorded move, from the
        // leadership the participants see leading: the test service's own.
        let step = leading_move_step(&service);
        let only_the_coordinator = BTreeSet::from([coordinator.clone()]);
        let gate = service
            .engage_cluster_entity_gates(
                ClusterEntityGateScope {
                    domain: &domain,
                    relays: &[],
                    targets: &EntityGateTargets::default(),
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    holder: GateHolder::Move(&step),
                    participants: EntityGateParticipants::AvailableAmong(&only_the_coordinator),
                    required_live_nodes: &[],
                    carriers: &RecordCarriers::default(),
                    engagement_order: &EntityGateEngagementOrder::default(),
                },
                deadline,
                None,
            )
            .await
            .assured("the coordinator engages the empty scope on itself");

        // While another task holds the gossip state, the drain starts: its watch of the former
        // owner waits for the state, the coordinator answers at once that its empty hold drained,
        // and the drain's last read of membership waits for the state behind the watch.
        let targets = EntityGateTargets::default();
        let gossip = service.inner.cluster.hold_gossip_state().await;
        {
            let drain = service.wait_for_cluster_entity_drain(
                &gate,
                &[],
                &targets,
                EntityGatePurpose::OwnershipHandoff,
                std::slice::from_ref(&coordinator),
                deadline,
            );
            tokio::pin!(drain);
            assert!(
                futures_util::poll!(drain.as_mut()).is_pending(),
                "the drain reads membership through the gossip state another task holds"
            );
            drop(gossip);

            nervix_primitives::time::timeout(Duration::from_secs(60), drain)
                .await
                .assured("the drain ends once the gossip state is free")
                .assured("the coordinator drained its empty hold and stays available");
        }
        nervix_primitives::time::timeout(
            Duration::from_secs(60),
            service.inner.cluster.status_lines(),
        )
        .await
        .assured("the drain leaves this node's gossip state free for its other readers");

        let mut gate = gate;
        gate.settle_at(service.inner.consensus.current_runtime_revision().await);
        service
            .release_cluster_entity_gates_and_wait_recording(gate, None)
            .await
            .assured("the coordinator releases the gate it holds on itself");

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).assured("the test database is removed after the test");
    }

    /// What a phase of an alteration's hold records of a planned subgraph pause: only the nodes it
    /// drains and the boundaries it closes. A domain pause has no phases to record.
    #[test]
    fn a_phase_of_an_alteration_hold_records_the_part_of_the_planned_pause_it_holds() {
        use meticulous::ResultExt as _;
        use nervix_models::{
            AttributedGateBoundary, AttributedImpactNode, BranchCoverage, ImpactAttribution,
            ImpactGateBoundary, ImpactNodeCoverage, ModelName, NodeRef, TransactionOperationRange,
        };

        use super::super::test_fixtures::named;

        let domain: DomainName = named("default");
        let operations = TransactionOperationRange::from_index_and_count(0, 1)
            .assured("the first operation of a transaction is addressable");
        let node = |name: &str| AttributedImpactNode {
            coverage: ImpactNodeCoverage::execution(
                NodeRef::new(ModelKind::Junction, named::<ModelName>(name)),
                BranchCoverage::Unparametrized,
            ),
            attribution: ImpactAttribution::for_range(operations),
        };
        let gate = |relay: &str| AttributedGateBoundary {
            boundary: ImpactGateBoundary {
                relay: named(relay),
                branches: BranchCoverage::Unparametrized,
            },
            attribution: ImpactAttribution::for_range(operations),
        };
        let planned = PauseRequirement::Subgraph {
            scope: QuiesceSubgraph::new(
                domain.clone(),
                [node("first"), node("second")],
                [gate("input"), gate("middle")],
            ),
        };
        let phase = EntityHoldPhase::new(
            vec![named("input")],
            EntityGateTargets::Entities(vec![NodeRef::new(
                ModelKind::Junction,
                named::<ModelName>("first"),
            )]),
            EntityHoldDrain::Emptied,
        );

        assert_eq!(
            phase_requirement(&planned, &phase),
            Some(PauseRequirement::Subgraph {
                scope: QuiesceSubgraph::new(domain.clone(), [node("first")], [gate("input")]),
            })
        );
        assert_eq!(
            phase_requirement(&PauseRequirement::Domain { domain }, &phase),
            None
        );
    }

    /// An alteration's hold engages its phases one after another, then the whole hold, and only
    /// then ends the phases: afterwards the whole hold alone is held, and every phase is recorded
    /// as released after it was confirmed.
    #[nervix_primitives::test(start_paused = true)]
    async fn an_alteration_hold_ends_its_phases_once_the_whole_hold_is_engaged() {
        use meticulous::ResultExt as _;
        use nervix_models::{
            ActualExecutionStepImpact, ExecutionStepImpactReport, ImpactReportCompleteness,
            ModelName, NodeRef, PlannedExecutionStepImpact, QuiescenceOutcome,
            TransactionOperationRange,
        };

        use super::super::test_fixtures::named;

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let domain: DomainName = named("default");
        let only_the_coordinator =
            BTreeSet::from([service.inner.consensus.local_node_id().clone()]);
        let first = NodeRef::new(ModelKind::Junction, named::<ModelName>("first"));
        let second = NodeRef::new(ModelKind::Junction, named::<ModelName>("second"));
        let relays = [
            named::<RelayName>("input"),
            named("middle"),
            named("shared"),
        ];
        let order = EntityHoldOrder::of_phases(
            vec![
                EntityHoldPhase::new(
                    vec![relays[0].clone()],
                    EntityGateTargets::Entities(vec![first.clone()]),
                    EntityHoldDrain::Emptied,
                ),
                EntityHoldPhase::new(
                    vec![relays[1].clone()],
                    EntityGateTargets::Entities(vec![second.clone()]),
                    EntityHoldDrain::Emptied,
                ),
            ],
            EntityHoldDrain::Emptied,
        );
        let targets = EntityGateTargets::Entities(vec![first, second]);
        let planned = PauseRequirement::Subgraph {
            scope: QuiesceSubgraph::new(domain.clone(), [], []),
        };
        let step = ExecutionStepImpactReport::new(
            TransactionOperationRange::from_index_and_count(0, 1)
                .assured("the first operation of a transaction is addressable"),
            PlannedExecutionStepImpact {
                completeness: ImpactReportCompleteness::Complete,
                pause: planned.clone(),
                effects: Default::default(),
            },
            ActualExecutionStepImpact::unattempted(),
        );
        let recorder = TransactionStepImpactRecorder::new(&step);
        let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(30);

        let gate = service
            .engage_cluster_entity_gates_in_order(
                ClusterEntityGateScope {
                    domain: &domain,
                    relays: &relays,
                    targets: &targets,
                    purpose: EntityGatePurpose::ModelAlteration,
                    holder: GateHolder::Coordinator,
                    participants: EntityGateParticipants::AvailableAmong(&only_the_coordinator),
                    required_live_nodes: &[],
                    carriers: &RecordCarriers::default(),
                    engagement_order: &EntityGateEngagementOrder::default(),
                },
                &order,
                deadline,
                Some((&recorder, planned)),
            )
            .await
            .assured("a node that runs none of the held relays drains each phase at once");

        let attempts = recorder.snapshot().quiescence;
        assert_eq!(
            attempts.len(),
            3,
            "two phases and the whole hold were requested"
        );
        for phase in &attempts[..2] {
            assert!(
                matches!(
                    phase.outcomes.as_slice(),
                    [
                        QuiescenceOutcome::Requested,
                        QuiescenceOutcome::Confirmed,
                        QuiescenceOutcome::Released
                    ]
                ),
                "{:?}",
                phase.outcomes
            );
        }
        assert!(matches!(
            attempts[2].outcomes.as_slice(),
            [QuiescenceOutcome::Requested, QuiescenceOutcome::Confirmed]
        ));
        assert!(
            service
                .inner
                .runtime
                .entity_gate_operation_is_held(&gate.held_for)
        );

        service
            .release_cluster_entity_gates_and_wait_recording(gate, Some(&recorder))
            .await
            .assured("the coordinator releases the whole hold it keeps on itself");
        assert!(matches!(
            recorder.snapshot().quiescence[2].outcomes.as_slice(),
            [
                QuiescenceOutcome::Requested,
                QuiescenceOutcome::Confirmed,
                QuiescenceOutcome::Released
            ]
        ));

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).assured("the test database is removed after the test");
    }
}
