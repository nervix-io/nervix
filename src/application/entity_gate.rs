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

use std::collections::BTreeSet;

use arch_into::ArchInto;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_interconnect::{
    DomainDrainStatusEnvelope, DomainDrainStatusRequest as RemoteDomainDrainStatusRequest,
    EmitterPublishingDrainStateEnvelope, EmitterPublishingDrainStatusEnvelope,
    EntityDrainConfirmation, EntityDrainStatusEnvelope,
    EntityDrainStatusRequest as RemoteEntityDrainStatusRequest, EntityGatePurpose,
    EntityGateReleaseRequest as RemoteEntityGateReleaseRequest,
    EntityGateRequest as RemoteEntityGateRequest, ExchangeDeadline, RemoteOperationFailure,
    RemoteOperationSubject, RequestError,
};
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, DomainName, EntityGateTargets, GateOperation, ModelKind,
    MoveStep, PauseRequirement, QuiesceSubgraph, RelayName, UnitKind,
};
use nervix_primitives::time::{interval, sleep, sleep_until};
use tracing::{debug, warn};

use super::{
    domain_lifecycle::DomainAlterError,
    session_service::SessionServiceImpl,
    transaction::{QuiescenceAttempt, TransactionStepImpactRecorder},
};
use crate::runtime::{DrainConfirmation, EntityGateLease};

#[derive(Debug, Clone, Copy, strum::Display)]
pub(in crate::application) enum EntityGateControlOperation {
    DomainDrainStatus,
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

#[derive(Debug, Clone)]
pub(in crate::application) struct DrainOutstanding {
    pub(in crate::application) domain: DomainName,
    pub(in crate::application) node: Option<ClusterNodeName>,
    pub(in crate::application) active_ingestors: u64,
    pub(in crate::application) active_generators: u64,
    pub(in crate::application) outstanding_acks: u64,
    pub(in crate::application) buffered_emitter_messages: u64,
    pub(in crate::application) emitter_publishing: Vec<EmitterPublishingDrainStatusEnvelope>,
    pub(in crate::application) status_error: Option<String>,
}

impl DrainOutstanding {
    fn write_emitter_publishing(
        &self,
        formatter: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        if self.emitter_publishing.is_empty() {
            return Ok(());
        }
        formatter.write_str(&emitter_publishing_drain_summary(&self.emitter_publishing))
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

impl std::fmt::Display for DrainOutstanding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let total = [
            self.active_ingestors,
            self.active_generators,
            self.outstanding_acks,
            self.buffered_emitter_messages,
        ]
        .into_iter()
        .try_fold(0_u64, u64::checked_add)
        .assured("every count totals work items this cluster already holds in memory");
        if let Some(node) = &self.node {
            write!(
                formatter,
                "timed out draining domain '{}' on node '{}': {} outstanding work item(s) \
                 (ingestors={}, generators={}, acknowledgements={}, emitter_buffers={}",
                self.domain.as_str(),
                node,
                total,
                self.active_ingestors,
                self.active_generators,
                self.outstanding_acks,
                self.buffered_emitter_messages,
            )?;
            self.write_emitter_publishing(formatter)?;
            formatter.write_str(")")
        } else if let Some(status_error) = &self.status_error {
            write!(
                formatter,
                "timed out draining domain '{}': {status_error}",
                self.domain.as_str()
            )
        } else {
            write!(
                formatter,
                "timed out draining domain '{}' because no node reported drain status",
                self.domain.as_str()
            )
        }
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
    purpose: EntityGatePurpose,
    /// What a release of the gate's holds follows, or nothing while the holds of a recorded move
    /// end by the move's record: each participant ends its hold once it applies the move's end.
    release: Option<HoldRelease>,
    /// Nodes the caller no longer waits for, whose release is sent again until they confirm it.
    background_releases: BTreeSet<ClusterNodeName>,
    impact_attempt: Option<QuiescenceAttempt>,
    release_owner: Option<SessionServiceImpl>,
}

enum EntityGateEngagementOutcome {
    Confirmed,
    Rejected(String),
    Uncertain(String),
}

impl EntityGateEngagementOutcome {
    fn message(&self) -> &str {
        match self {
            Self::Confirmed => "entity gate engagement confirmed",
            Self::Rejected(message) | Self::Uncertain(message) => message,
        }
    }
}

struct PendingClusterEntityGateRelease {
    held_for: GateOperation,
    domain: DomainName,
    nodes: BTreeSet<ClusterNodeName>,
    release: HoldRelease,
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
/// what its holds are kept for, and which nodes it asks to hold them.
#[derive(Clone, Copy)]
pub(in crate::application) struct ClusterEntityGateScope<'a> {
    pub(in crate::application) domain: &'a DomainName,
    pub(in crate::application) relays: &'a [RelayName],
    pub(in crate::application) targets: &'a EntityGateTargets,
    pub(in crate::application) purpose: EntityGatePurpose,
    pub(in crate::application) holder: GateHolder<'a>,
    pub(in crate::application) participants: EntityGateParticipants<'a>,
}

/// What the holds of one cluster-wide entity gate are kept for.
#[derive(Clone, Copy)]
pub(in crate::application) enum GateHolder<'a> {
    /// An operation this coordinator runs, under a coordination identity the gate draws.
    Coordinator,
    /// A step of a recorded move, whose holds end by the move's record.
    Move(&'a MoveStep),
}

#[derive(Clone, Copy)]
struct EntityGateStatusQuery<'a> {
    held_for: &'a GateOperation,
    domain: &'a DomainName,
    relays: &'a [RelayName],
    targets: &'a EntityGateTargets,
    purpose: EntityGatePurpose,
    deadline: nervix_primitives::time::Instant,
    /// The coordinator's round of readings this one belongs to.
    round: u64,
}

impl ClusterEntityGate {
    fn new(
        service: &SessionServiceImpl,
        held_for: GateOperation,
        domain: &DomainName,
        purpose: EntityGatePurpose,
    ) -> Self {
        let release = match &held_for {
            GateOperation::Coordination(_) => Some(HoldRelease::AtOnce),
            GateOperation::Move(_) => None,
        };
        Self {
            held_for,
            domain: domain.clone(),
            nodes: BTreeSet::new(),
            purpose,
            release,
            background_releases: BTreeSet::new(),
            impact_attempt: None,
            release_owner: Some(service.clone()),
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
        if self.purpose == EntityGatePurpose::OwnershipHandoff {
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
    pub(in crate::application) fn local_domain_drain_status(
        &self,
        domain: &DomainName,
    ) -> DomainDrainStatusEnvelope {
        let status = self.inner.runtime.domain_drain_status(domain);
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
        }
    }

    /// Ask `node_id` how far its part of `domain` drained. The answer waits for a live node until
    /// `deadline`, the drain's own ceiling.
    pub(in crate::application) async fn domain_drain_status_on_node(
        &self,
        node_id: &ClusterNodeName,
        domain: &DomainName,
        deadline: nervix_primitives::time::Instant,
    ) -> error_stack::Result<DomainDrainStatusEnvelope, EntityGateControlError> {
        if node_id == self.inner.consensus.local_node_id() {
            self.inner.runtime.force_flush_domain_if_idle(domain);
            return Ok(self.local_domain_drain_status(domain));
        }
        self.inner
            .interconnect
            .request_by(
                node_id,
                RemoteDomainDrainStatusRequest {
                    domain: domain.clone(),
                },
                ExchangeDeadline::OperationCeiling(deadline),
            )
            .await
            .change_context(EntityGateControlError::Request {
                operation: EntityGateControlOperation::DomainDrainStatus,
                domain: domain.clone(),
                node: node_id.clone(),
            })?
            .result
            .map_err(|failure| {
                Report::new(EntityGateControlError::Remote {
                    operation: EntityGateControlOperation::DomainDrainStatus,
                    failure,
                })
            })
    }

    pub(in crate::application) fn local_entity_drain_status(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
        round: u64,
    ) -> Result<EntityDrainStatusEnvelope, RemoteOperationFailure> {
        // A drained reading takes the hold of a recorded move up, after which no deadline ends the
        // hold, so only the leadership this node sees leading may read it.
        if purpose == EntityGatePurpose::OwnershipHandoff {
            self.require_leading_move_holder(held_for, domain)?;
        }
        let status = self
            .inner
            .runtime
            .entity_gate_operation_drain_status(held_for, domain, relays, targets, purpose, round)
            .map_err(|error| {
                error
                    .current_context()
                    .as_remote_failure(RemoteOperationSubject::Domain {
                        domain: domain.clone(),
                    })
            })?;
        let emitter_publishing = status
            .emitter_publishing
            .into_iter()
            .map(emitter_publishing_drain_status_envelope)
            .collect();
        let confirmation = match status.confirmation {
            Some(DrainConfirmation::Confirmed) => Some(EntityDrainConfirmation::Confirmed),
            Some(DrainConfirmation::Unconfirmed) => Some(EntityDrainConfirmation::Unconfirmed),
            None => None,
        };
        Ok(EntityDrainStatusEnvelope {
            buffered_relay_batches: status.buffered_relay_batches.arch_into(),
            node_work_items: status.node_work_items.arch_into(),
            outstanding_acks: status.outstanding_acks.arch_into(),
            emitter_publishing,
            admitting_relays: status.admitting_relays.arch_into(),
            confirmation,
        })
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
        let response = loop {
            let remaining =
                deadline.saturating_duration_since(nervix_primitives::time::Instant::now());
            let deadline_millis = u64::try_from(remaining.as_millis().max(1)).unwrap_or(u64::MAX);
            #[cfg(feature = "testing")]
            let broken_stream = purpose == EntityGatePurpose::OwnershipHandoff
                && self
                    .inner
                    .runtime
                    .take_handoff_engagement_transport_failure(domain);
            #[cfg(not(feature = "testing"))]
            let broken_stream = false;
            #[cfg(feature = "testing")]
            let lost_request = purpose == EntityGatePurpose::OwnershipHandoff
                && self
                    .inner
                    .runtime
                    .loses_handoff_gate_engagement(self.inner.consensus.local_node_id(), node_id);
            #[cfg(not(feature = "testing"))]
            let lost_request = false;
            let response = if broken_stream {
                Err(Report::new(nervix_interconnect::RequestError::Transport {
                    node: node_id.clone(),
                    request:
                        <RemoteEntityGateRequest as nervix_interconnect::InterconnectRequest>::NAME,
                    reason: "injected broken interconnect stream".to_string(),
                }))
            } else if lost_request {
                // A link that loses the request delivers nothing, so the engagement waits for
                // its answer until the gate's own deadline.
                nervix_primitives::declare_timer!(
                    deadline,
                    "A test that loses the request waits until the gate's deadline to return its \
                     refusal",
                    sleep_until(deadline)
                )
                .await;
                Err(Report::new(nervix_interconnect::RequestError::DeadlinePassed {
                    node: node_id.clone(),
                    request:
                        <RemoteEntityGateRequest as nervix_interconnect::InterconnectRequest>::NAME,
                    deadline: nervix_interconnect::ExchangeDeadlineKind::OperationCeiling,
                }))
            } else {
                // The participant answers once its gate holds. A participant that is slow while
                // it lives costs the engagement latency; only its liveness, or the gate's own
                // deadline, ends the wait.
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
                        },
                        ExchangeDeadline::OperationCeiling(deadline),
                    )
                    .await
            };
            match response {
                Ok(response) => break response,
                Err(error)
                    if purpose == EntityGatePurpose::OwnershipHandoff
                        && matches!(
                            error.current_context(),
                            nervix_interconnect::RequestError::Transport { .. }
                        )
                        && nervix_primitives::time::Instant::now() < deadline =>
                {
                    // A broken stream leaves delivery as uncertain as a lost reply: a receiver
                    // that admitted the request finishes the engagement itself, and a retry of
                    // the same identity and scope observes that operation. The pause gives the
                    // transport time to replace the connection; the deadline bounds the retries.
                    nervix_primitives::task::consume_budget().await;
                    debug!(
                        domain = domain.as_str(),
                        node = %node_id,
                        error = %format_args!("{error:#}"),
                        "retrying an ownership-handoff gate engagement after a transport failure"
                    );
                    let remaining =
                        deadline.saturating_duration_since(nervix_primitives::time::Instant::now());
                    nervix_primitives::expect_lint!(nervix::undeclared_timer, "Resends a handoff gate engagement after a broken stream. https://app.clickup.com/t/86bd9gtwp", sleep(
                        remaining.min(
                            self.inner
                                .operational
                                .control_plane
                                .entity_gate_engagement_retry_interval(),
                        ),
                    ))
                    .await;
                }
                Err(error) => return EntityGateEngagementOutcome::Uncertain(error.to_string()),
            }
        };
        match response.result {
            Ok(()) => EntityGateEngagementOutcome::Confirmed,
            Err(failure) => EntityGateEngagementOutcome::Rejected(failure.to_string()),
        }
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

    async fn entity_drain_status_on_node(
        &self,
        node_id: &ClusterNodeName,
        query: EntityGateStatusQuery<'_>,
    ) -> error_stack::Result<EntityDrainStatusEnvelope, EntityGateControlError> {
        let EntityGateStatusQuery {
            held_for,
            domain,
            relays,
            targets,
            purpose,
            deadline,
            round,
        } = query;
        if node_id == self.inner.consensus.local_node_id() {
            let status = self
                .local_entity_drain_status(held_for, domain, relays, targets, purpose, round)
                .map_err(|failure| {
                    Report::new(EntityGateControlError::Remote {
                        operation: EntityGateControlOperation::EntityDrainStatus,
                        failure,
                    })
                })?;
            if status.buffered_relay_batches != 0
                || status.node_work_items != 0
                || status.outstanding_acks != 0
            {
                self.inner.runtime.force_flush_domain_if_idle(domain);
            }
            return Ok(status);
        }
        self.inner
            .interconnect
            .request_by(
                node_id,
                RemoteEntityDrainStatusRequest {
                    operation: held_for.clone(),
                    domain: domain.clone(),
                    relays: relays.to_vec(),
                    targets: targets.clone(),
                    purpose,
                    round,
                },
                ExchangeDeadline::OperationCeiling(deadline),
            )
            .await
            .change_context(EntityGateControlError::Request {
                operation: EntityGateControlOperation::EntityDrainStatus,
                domain: domain.clone(),
                node: node_id.clone(),
            })?
            .result
            .map_err(|failure| {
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

    fn schedule_cluster_entity_gate_release(&self, release: PendingClusterEntityGateRelease) {
        let service = self.clone();
        self.inner.service_tasks.spawn(async move {
            service.retry_cluster_entity_gate_release(release).await;
        });
    }

    async fn retry_cluster_entity_gate_release(
        &self,
        mut pending: PendingClusterEntityGateRelease,
    ) {
        let release = pending.release;
        while !pending.nodes.is_empty() {
            nervix_primitives::task::consume_budget().await;
            // A node that left the cluster holds nothing a release could end.
            let topology = self.inner.consensus.schedule_topology();
            #[cfg(feature = "testing")]
            let pending_before_membership_check =
                release.settled_at().map(|_| pending.nodes.clone());
            pending
                .nodes
                .retain(|node| topology.members().contains(node));
            #[cfg(feature = "testing")]
            if let Some(before) = pending_before_membership_check {
                for departed in before.difference(&pending.nodes) {
                    self.inner
                        .runtime
                        .fault_injection()
                        .record_ownership_handoff_release(
                            &pending.domain,
                            departed,
                            crate::OwnershipHandoffReleaseEvent::ParticipantLeft,
                        );
                }
            }
            let nodes = pending.nodes.clone();
            for node in nodes {
                nervix_primitives::task::consume_budget().await;
                let result = nervix_primitives::select! {
                    _ = self.inner.drain_support_shutdown.cancelled() => return,
                    result = self.release_entity_gate_on_node(
                        &node,
                        &pending.held_for,
                        &pending.domain,
                        release,
                    ) => result,
                };
                match result {
                    Ok(()) => {
                        pending.nodes.remove(&node);
                    }
                    Err(error) => {
                        #[cfg(feature = "testing")]
                        if release.settled_at().is_some()
                            && error.contains::<nervix_interconnect::RequestError>()
                        {
                            self.inner
                                .runtime
                                .fault_injection()
                                .record_ownership_handoff_release(
                                    &pending.domain,
                                    &node,
                                    crate::OwnershipHandoffReleaseEvent::RetryUnanswered,
                                );
                        }
                        debug!(
                            domain = pending.domain.as_str(),
                            held_for = %pending.held_for,
                            %node,
                            error = %format_args!("{error:#}"),
                            "entity gate release retry remains pending"
                        );
                    }
                }
            }
            if pending.nodes.is_empty() {
                return;
            }
            nervix_primitives::select! {
                _ = self.inner.drain_support_shutdown.cancelled() => return,
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Background resend of gate releases a node did not confirm. https://app.clickup.com/t/86bd9gtwp", sleep(self.inner.operational.control_plane.entity_gate_release_retry_interval())) => {}
            }
        }
    }

    pub(in crate::application) async fn engage_cluster_entity_gates(
        &self,
        scope: ClusterEntityGateScope<'_>,
        deadline: nervix_primitives::time::Instant,
        impact: Option<(&TransactionStepImpactRecorder, PauseRequirement)>,
    ) -> Result<ClusterEntityGate, Report<DomainAlterError>> {
        let ClusterEntityGateScope {
            domain,
            relays,
            targets,
            purpose,
            ..
        } = scope;
        let ingestors = targets
            .entities()
            .into_iter()
            .filter(|entity| entity.kind == ModelKind::Ingestor)
            .collect::<Vec<_>>();
        let intake_targets = EntityGateTargets::Entities(ingestors.clone());
        let alters_entities = matches!(
            purpose,
            EntityGatePurpose::ModelAlteration | EntityGatePurpose::PartitionChange
        );
        if !alters_entities || relays.is_empty() || ingestors.is_empty() {
            return self
                .engage_cluster_entity_gate_scope(scope, deadline, impact)
                .await;
        }

        // A route may own an admitted partial batch that has not entered its relay yet. Closing
        // that relay first would park the batch behind the very gate waiting for its ACK root.
        // Hold ingestor admission on every node and drain those roots with the relay still open.
        let intake_impact = match &impact {
            Some((recorder, PauseRequirement::Subgraph { scope })) => Some((
                *recorder,
                PauseRequirement::Subgraph {
                    scope: QuiesceSubgraph::new(
                        domain.clone(),
                        scope
                            .nodes()
                            .iter()
                            .filter(|node| ingestors.contains(&node.coverage.node))
                            .cloned(),
                        [],
                    ),
                },
            )),
            _ => None,
        };
        let intake_recorder = intake_impact.as_ref().map(|(recorder, _)| *recorder);
        let intake_scope = ClusterEntityGateScope {
            relays: &[],
            targets: &intake_targets,
            ..scope
        };
        let intake_gate = self
            .engage_cluster_entity_gate_scope(intake_scope, deadline, intake_impact)
            .await?;
        if let Err(error) = self
            .wait_for_cluster_entity_drain(
                &intake_gate,
                &[],
                &intake_targets,
                purpose,
                &[],
                deadline,
            )
            .await
        {
            if let (Some(recorder), Some(attempt)) = (intake_recorder, intake_gate.impact_attempt())
            {
                recorder.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Quiescence,
                    error.to_string(),
                );
            }
            self.release_cluster_entity_gates_recording(intake_gate, intake_recorder)
                .await;
            return Err(error);
        }

        let recorder = impact.as_ref().map(|(recorder, _)| *recorder);
        let gate = match self
            .engage_cluster_entity_gate_scope(scope, deadline, impact)
            .await
        {
            Ok(gate) => gate,
            Err(error) => {
                self.release_cluster_entity_gates_recording(intake_gate, intake_recorder)
                    .await;
                return Err(error);
            }
        };
        // The full hold now owns source suspension too. Overlap the two lifetimes so neither
        // cancellation nor releasing the intake-only hold can reopen admission between phases.
        if let Err(error) = self
            .release_cluster_entity_gates_and_wait_recording(intake_gate, intake_recorder)
            .await
        {
            self.release_cluster_entity_gates_recording(gate, recorder)
                .await;
            return Err(error.change_context(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: purpose.operation_name(),
                reason: "failed to release the drained ingestor admission hold".to_string(),
            }));
        }
        Ok(gate)
    }

    /// The nodes a gate engages, in name order: the available nodes and the coordinator itself,
    /// kept only where `participants` names them.
    async fn entity_gate_nodes(
        &self,
        participants: EntityGateParticipants<'_>,
    ) -> BTreeSet<ClusterNodeName> {
        let mut nodes = self
            .available_node_ids()
            .await
            .into_iter()
            .collect::<BTreeSet<_>>();
        nodes.insert(self.inner.consensus.local_node_id().clone());
        if let EntityGateParticipants::AvailableAmong(participants) = participants {
            nodes.retain(|node| participants.contains(node));
        }
        nodes
    }

    async fn engage_cluster_entity_gate_scope(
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
        } = scope;
        let nodes = self.entity_gate_nodes(participants).await;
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
        let mut gate = ClusterEntityGate::new(self, held_for.clone(), domain, purpose);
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
                    },
                )
                .await;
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
                        | EntityGateEngagementOutcome::Uncertain(_) => impact.uncertain(
                            attempt,
                            nervix_models::ImpactDiagnosticKind::Quiescence,
                            engagement.message(),
                        ),
                        EntityGateEngagementOutcome::Confirmed => {}
                    }
                }
                let may_have_engaged = engaged_node
                    || matches!(&engagement, EntityGateEngagementOutcome::Uncertain(_));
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

    /// Extends the hold of a planned move by the move's next wave. Every participant of the wave
    /// is asked to hold the wave's whole scope: a node the hold already holds adds the relays and
    /// units the wave adds, and a node the wave adds engages the hold as it stands with it. The
    /// move's record ends the hold on every node it reached, so a wave that fails releases nothing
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
            ..
        } = scope;
        let nodes = self.entity_gate_nodes(participants).await;
        let held_for = gate.held_for.clone();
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
                    },
                )
                .await;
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
        }
        Ok(())
    }

    pub(in crate::application) async fn wait_for_cluster_entity_drain(
        &self,
        gate: &ClusterEntityGate,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
        required_live_nodes: &[ClusterNodeName],
        deadline: nervix_primitives::time::Instant,
    ) -> Result<(), Report<DomainAlterError>> {
        let domain = &gate.domain;
        let mut polling = nervix_primitives::expect_lint!(nervix::undeclared_timer, "The leader asks every gated node for its drain counts until all are zero. https://app.clickup.com/t/86bd9gmuc", interval(self.cluster_parameters().entity_gate_poll_interval()));
        polling.set_missed_tick_behavior(nervix_primitives::time::MissedTickBehavior::Skip);
        let mut last_status = None::<(ClusterNodeName, EntityDrainStatusEnvelope)>;
        // Gated nodes that left the cluster while the gate drained. A gate's participants are the
        // live nodes, and a node that left admits nothing more and has nothing in motion that the
        // gate could still wait for, so it is not asked again, as a node that had already left
        // when the gate engaged was never asked.
        let mut departed = BTreeSet::<ClusterNodeName>::new();
        // A planned move's drain stands only once a second round confirms it, which the coordinator
        // reads at once, without waiting for the next poll.
        let mut round = 0_u64;
        let mut confirming = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            if !confirming {
                polling.tick().await;
            }
            round = round
                .checked_add(1)
                .assured("a drain takes fewer rounds than a u64 counts");
            #[cfg(feature = "testing")]
            let force_timeout = self
                .forced_entity_drain_timeout(domain, purpose, relays, targets)
                .await;
            #[cfg(not(feature = "testing"))]
            let force_timeout = false;
            if !required_live_nodes.is_empty() {
                let live_nodes = self
                    .available_node_ids()
                    .await
                    .into_iter()
                    .collect::<BTreeSet<_>>();
                if let Some(node) = required_live_nodes
                    .iter()
                    .find(|node| !live_nodes.contains(*node))
                {
                    return Err(Report::new(DomainAlterError::EntityGate {
                        domain: domain.clone(),
                        operation: purpose.operation_name(),
                        reason: format!(
                            "former owner '{node}' became unavailable during ownership handoff"
                        ),
                    }));
                }
            }
            let mut all_drained = true;
            let mut all_confirmed = true;
            for node in &gate.nodes {
                nervix_primitives::task::consume_budget().await;
                if departed.contains(node) {
                    continue;
                }
                match self
                    .entity_drain_status_on_node(
                        node,
                        EntityGateStatusQuery {
                            held_for: &gate.held_for,
                            domain,
                            relays,
                            targets,
                            purpose,
                            deadline,
                            round,
                        },
                    )
                    .await
                {
                    Ok(status) if Self::reads_drained(&status) => {
                        if status.confirmation == Some(EntityDrainConfirmation::Unconfirmed) {
                            all_confirmed = false;
                            last_status = Some((node.clone(), status));
                        }
                    }
                    Ok(status) => {
                        all_drained = false;
                        last_status = Some((node.clone(), status));
                    }
                    Err(error) => {
                        if required_live_nodes.iter().any(|required| required == node) {
                            return Err(Report::new(DomainAlterError::EntityGate {
                                domain: domain.clone(),
                                operation: purpose.operation_name(),
                                reason: format!(
                                    "former owner '{node}' became unavailable during ownership \
                                     handoff: {error}"
                                ),
                            }));
                        }
                        if Self::drain_status_target_left(&error) {
                            debug!(
                                domain = domain.as_str(),
                                %node,
                                "a gated node left the cluster, so the gate no longer waits for it"
                            );
                            departed.insert(node.clone());
                            continue;
                        }
                        all_drained = false;
                        if nervix_primitives::time::Instant::now() >= deadline {
                            warn!(
                                domain = domain.as_str(),
                                %node, error = %format_args!("{error:#}"), "failed to retrieve entity drain status"
                            );
                        }
                    }
                }
            }
            if all_drained && all_confirmed && !force_timeout {
                return Ok(());
            }
            // A round that drained everywhere but left a reading unconfirmed is confirmed at once.
            // A confirming round that a batch moved under waits for the next poll, so batches that
            // keep moving never make the coordinator read without pause.
            confirming = all_drained && !confirming;
            if force_timeout || nervix_primitives::time::Instant::now() >= deadline {
                let Some((pending_node, last_status)) = last_status.or_else(|| {
                    // A gate holding no nodes has nothing left to drain, so there is no pending
                    // node to name and no timeout to report.
                    Some((
                        gate.nodes.first().cloned()?,
                        EntityDrainStatusEnvelope {
                            buffered_relay_batches: 0,
                            node_work_items: 0,
                            outstanding_acks: 0,
                            emitter_publishing: Vec::new(),
                            admitting_relays: 0,
                            confirmation: None,
                        },
                    ))
                }) else {
                    return Ok(());
                };
                return Err(Report::new(DomainAlterError::EntityQuiesceTimeout {
                    domain: domain.clone(),
                    operation: purpose.operation_name(),
                    pending_node,
                    buffered_relay_batches: last_status.buffered_relay_batches.arch_into(),
                    node_work_items: last_status.node_work_items.arch_into(),
                    outstanding_acks: last_status.outstanding_acks.arch_into(),
                    admitting_relays: last_status.admitting_relays.arch_into(),
                    emitter_publishing: emitter_publishing_drain_summary(
                        &last_status.emitter_publishing,
                    ),
                }));
            }
        }
    }

    /// Whether one node's reading found nothing the hold waits for: no relay batch, no unit work,
    /// no outstanding acknowledgement, and no relay that admitted a batch while the node read.
    fn reads_drained(status: &EntityDrainStatusEnvelope) -> bool {
        status.buffered_relay_batches == 0
            && status.node_work_items == 0
            && status.outstanding_acks == 0
            && status.admitting_relays == 0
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

    pub(in crate::application) async fn release_cluster_entity_gates_recording(
        &self,
        gate: ClusterEntityGate,
        impact: Option<&TransactionStepImpactRecorder>,
    ) -> bool {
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
        let mut every_release_confirmed = true;
        while !gate.nodes.is_empty() {
            nervix_primitives::task::consume_budget().await;
            let available_nodes = self
                .available_node_ids()
                .await
                .into_iter()
                .collect::<BTreeSet<_>>();
            let nodes = gate.nodes.clone();
            for node in nodes {
                nervix_primitives::task::consume_budget().await;
                if node != *self.inner.consensus.local_node_id() && !available_nodes.contains(&node)
                {
                    every_release_confirmed = false;
                    gate.leave_to_background(node);
                    continue;
                }
                if self
                    .release_entity_gate_on_node(&node, &gate.held_for, &gate.domain, release)
                    .await
                    .is_ok()
                {
                    gate.mark_released(&node);
                }
            }
            if gate.nodes.is_empty() {
                gate.finish_releases();
                return Ok(every_release_confirmed);
            }
            nervix_primitives::select! {
                _ = self.inner.drain_support_shutdown.cancelled() => {
                    return Err(Report::new(EntityGateControlError::ReleaseInterrupted {
                        domain: gate.domain.clone(),
                    }));
                }
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "The caller's wait for every gate release. https://app.clickup.com/t/86bd9gtwp", sleep(self.inner.operational.control_plane.entity_gate_release_retry_interval())) => {}
            }
        }
        gate.finish_releases();
        Ok(every_release_confirmed)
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

    use super::{
        super::test_fixtures::{TestService, build_test_service},
        *,
    };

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
        let coordination = GateOperation::Coordination(
            service
                .inner
                .interconnect
                .next_coordination_identity()
                .expect("the test transport has coordination capacity"),
        );
        let error = service
            .domain_drain_status_on_node(
                &peer,
                &domain,
                nervix_primitives::time::Instant::now() + Duration::from_secs(2),
            )
            .await
            .expect_err("a participant that left cannot answer domain drain status");
        assert!(
            matches!(error.current_context(), EntityGateControlError::Request { operation: EntityGateControlOperation::DomainDrainStatus, domain: actual_domain, node } if actual_domain == &domain && node == &peer)
        );
        assert!(error.contains::<nervix_interconnect::RequestError>());
        let error = service
            .entity_drain_status_on_node(
                &peer,
                EntityGateStatusQuery {
                    held_for: &coordination,
                    domain: &domain,
                    relays: &[],
                    targets: &EntityGateTargets::default(),
                    purpose: EntityGatePurpose::ModelAlteration,
                    deadline: nervix_primitives::time::Instant::now() + Duration::from_secs(2),
                    round: 1,
                },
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
        let coordination = GateOperation::Coordination(
            service
                .inner
                .interconnect
                .next_coordination_identity()
                .expect("the test transport has coordination capacity"),
        );
        let query = EntityGateStatusQuery {
            held_for: &coordination,
            domain: &domain,
            relays: &[],
            targets: &EntityGateTargets::default(),
            purpose: EntityGatePurpose::ModelAlteration,
            deadline: nervix_primitives::time::Instant::now() + Duration::from_secs(30),
            round: 1,
        };
        let error = service
            .entity_drain_status_on_node(local, query)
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
                    deadline: query.deadline,
                    reason: "typed gate release test",
                },
            )
            .await
            .expect("the empty gate scope engages");
        service
            .entity_drain_status_on_node(local, query)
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
        use meticulous::{OptionExt as _, ResultExt as _};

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
        let tenure = service
            .inner
            .consensus
            .current_leader_tenure()
            .assured("the test service leads its one-node cluster");
        let step = nervix_models::MoveStep {
            id: nervix_models::MoveId::from_u128(1),
            leader: tenure.leader_id().clone(),
            term: tenure.term(),
            recorded_at: 0,
        };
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
}
