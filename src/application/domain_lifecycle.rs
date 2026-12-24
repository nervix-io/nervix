//! Creating, altering, starting and stopping a domain.
//!
//! Layer: control plane.
//!
//! - **Owns.** The domain lifecycle commands, the pause and drain an alteration or backup needs,
//!   and the rollback when one of its steps fails.
//! - **Depends on.** Consensus for the domain record, the registry for its models, and the entity
//!   gate to hold the domain while it changes.
//! - **Must not know.** How the domain's graph is scheduled or executed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    pin::Pin,
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use nervix_consensus::{
    ConsensusConflict, ConsensusError, DomainMutationLease, OrphanedPauseRecovery,
};
use nervix_interconnect::{
    DomainDrainStatusEnvelope, PausedDomainDrainRequest, PausedDrainStep, RemoteOperationFailure,
    backup::{BackupCutDrainRequest, BackupCutDrainStep, BackupDrainStatus},
};
use nervix_models::{
    ClusterNodeName, CreateDomain, CreateStatement, DomainClockState, DomainName, DomainStartPoint,
    DomainState, DomainStatus, NodeRef, QuiesceLevel, TimestampError,
};
use nervix_primitives::{
    sync::watch,
    time::{Instant, sleep_until},
};
use nervix_recovery::Discarded as _;
use thiserror::Error;

use super::{
    backup::cut_reach::CutReach,
    command_result::{CommandDisposition, CommandResult, OutcomeUnknownCause},
    domain_clock::current_timestamp,
    entity_gate::{
        AskAgain, DrainAskError, DrainOutstanding, PendingPart, PendingReading, UnansweredDrain,
        domain_drain_status_envelope,
    },
    maintenance::ApplyingRefusal,
    model_mutation::{command_error, command_ok, command_ok_already_existed},
    session_service::{ApplicationBound, SessionServiceImpl},
    transaction::{QuiescenceAttempt, TransactionStepImpactRecorder},
};
use crate::runtime::{LocalDomainDrainStatus, RuntimeError};

mod paused_drain_rounds;
use paused_drain_rounds::{PausedDrainRounds, PausedRound, PausedRoundEnd};

#[derive(Debug, Error)]
pub(in crate::application) enum DomainAlterError {
    #[error("domain '{domain}' already has a model alteration in progress")]
    ConcurrentAlter { domain: DomainName },
    #[error("{outstanding}")]
    QuiesceTimeout { outstanding: DrainOutstanding },
    /// The drain question's report is beneath when the pending node's question ended without an
    /// answer.
    #[error("timed out draining domain '{domain}' for backup: {outstanding}")]
    BackupQuiesceTimeout {
        domain: DomainName,
        outstanding: CutOutstanding,
    },
    /// The node that coordinates the drain of a paused domain applied no runtime state yet, so it
    /// cannot name the state that paused the domain.
    #[error("cannot drain domain '{domain}': this node applied no cluster state that paused it")]
    PauseUnapplied { domain: DomainName },
    /// The node that coordinated the drain of a paused domain no longer leads the cluster. What it
    /// observed of the leadership is beneath. The node that leads now drains the pause.
    #[error("cannot go on draining domain '{domain}': this node no longer leads the cluster")]
    LeadershipPassedOn { domain: DomainName },
    #[error(
        "timed out draining domain '{domain}' for {operation}: pending_node={pending_node}, \
         relay_buffers={buffered_relay_batches}, node_work_items={node_work_items}, \
         outstanding_acks={outstanding_acks}{emitter_publishing}"
    )]
    EntityQuiesceTimeout {
        domain: DomainName,
        operation: &'static str,
        pending_node: ClusterNodeName,
        buffered_relay_batches: usize,
        node_work_items: usize,
        outstanding_acks: usize,
        emitter_publishing: String,
    },
    #[error("failed {operation} gate in domain '{domain}': {reason}")]
    EntityGate {
        domain: DomainName,
        operation: &'static str,
        reason: String,
    },
    /// The consensus report of the pause is beneath.
    #[error("failed to pause domain '{domain}' for model alteration")]
    PauseDomain { domain: DomainName },
    /// The runtime's report of the cluster state it could not apply is beneath.
    #[error("failed to stop ingestion in domain '{domain}' for model alteration")]
    StopIngestion { domain: DomainName },
    /// A backup cut's deadline ended the application of its pause before every live node applied
    /// it. The runtime's report of the wait the deadline ended is beneath.
    #[error("timed out applying the backup pause of domain '{domain}'")]
    BackupPauseTimeout { domain: DomainName },
    /// The consensus report of the resume is beneath.
    #[error("failed to resume domain '{domain}' after model alteration")]
    ResumeDomain { domain: DomainName },
    /// The licensing stop gate refused the resume, and the licensing stop that ends the pause
    /// instead failed. The consensus report of the stop is beneath.
    #[error("failed to stop domain '{domain}' for licensing after model alteration")]
    LicensingStop { domain: DomainName },
    /// The runtime's report of the cluster state it could not apply is beneath.
    #[error("failed to restore ingestion in domain '{domain}' after model alteration")]
    RestoreIngestion { domain: DomainName },
    /// The alteration failed after its domain paused, and resuming the domain failed too. Both
    /// reports are beneath: the alteration's failure, then the resume's.
    #[error("failed to resume domain '{domain}' after its model alteration was abandoned")]
    ResumeAfterAbandonedAlter { domain: DomainName },
    #[error("failed to roll back model alteration in domain '{domain}': {reason}")]
    Rollback { domain: DomainName, reason: String },
}

/// How a paused domain's drain observes its work, and what bounds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum DomainDrainMode<'a> {
    /// A model alteration's drain, which gives every node `timeout` from when the drain begins. The
    /// processors whose state the alteration ends send what they hold or what falls due in them
    /// during it.
    Alteration {
        timeout: Duration,
        ending_processors: &'a [NodeRef],
    },
    /// A quiesced backup cut's drain, which polls until the cut's own `deadline`. The cut counts
    /// its budget from before its lease, so the steps before the drain have already spent part of
    /// it. The deadline also ends the pause's application: the cut never waits for the cluster to
    /// apply its pause past it.
    Backup { deadline: Instant },
}

impl DomainDrainMode<'_> {
    /// What ends the waits of the pause's application. An alteration's pause waits as long as the
    /// cluster's own budget allows, and a backup cut's pause ends at the cut's deadline.
    fn application_bound(self) -> ApplicationBound {
        match self {
            Self::Alteration { .. } => ApplicationBound::ClusterBudget,
            Self::Backup { deadline } => ApplicationBound::Deadline(deadline),
        }
    }
}

/// What `coordinator` asks one node to drain of a paused domain: its part once it applied `revision`,
/// the state that paused the domain, and put the domain's units on the course that `step` gives them.
/// Those of `ending_processors` end with the state they keep.
#[derive(Debug, Clone, Copy)]
struct PausedDrainQuestion<'a> {
    coordinator: &'a ClusterNodeName,
    domain: &'a DomainName,
    revision: u64,
    step: PausedDrainStep,
    ending_processors: &'a [NodeRef],
}

/// One drain of a paused domain, whose rounds all ask the same nodes and share one deadline.
struct PausedDrain<'a> {
    /// This node, which leads the cluster as it begins the drain.
    coordinator: &'a ClusterNodeName,
    domain: &'a DomainName,
    nodes: BTreeSet<ClusterNodeName>,
    revision: u64,
    deadline: Instant,
    ending_processors: &'a [NodeRef],
}

impl PausedDrain<'_> {
    /// What `round` asks each node.
    fn question(&self, round: PausedRound) -> PausedDrainQuestion<'_> {
        PausedDrainQuestion {
            coordinator: self.coordinator,
            domain: self.domain,
            revision: self.revision,
            step: round.step(),
            ending_processors: self.ending_processors,
        }
    }
}

/// What a backup cut's drain still waited for when the cut's deadline passed.
#[derive(Debug, Clone)]
pub(in crate::application) struct CutOutstanding {
    /// The step of the cut's drain the deadline ended.
    pub(in crate::application) step: BackupCutDrainStep,
    /// The first node, in name order, that had not reached the step.
    pub(in crate::application) pending: Option<PendingPart<BackupDrainStatus>>,
}

impl std::fmt::Display for CutOutstanding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let step = match self.step {
            BackupCutDrainStep::Quiet => "while every node released its admitted work",
            BackupCutDrainStep::Confirm => "while every node flushed to confirm that nothing moved",
            BackupCutDrainStep::StillQuiet => {
                "while every node was looked at after the confirming flush"
            }
        };
        let Some(PendingPart { node, reading }) = &self.pending else {
            return formatter.write_str(step);
        };
        match reading {
            PendingReading::Holds(status) => write!(
                formatter,
                "node '{node}' still held work {step} (admitting_ingestors={}, \
                 active_generators={}, admitted_acks={}, admitting_relays={}, \
                 buffered_relay_batches={}, node_work_items={}, buffered_emitter_messages={}, \
                 publishing_emitters={}, parked_required_waits={}, force_flush_obligations={})",
                status.admitting_ingestors,
                status.active_generators,
                status.admitted_acks,
                status.admitting_relays,
                status.buffered_relay_batches,
                status.node_work_items,
                status.buffered_emitter_messages,
                status.publishing_emitters,
                status.parked_required_waits,
                status.force_flush_obligations,
            ),
            PendingReading::Unannounced => {
                write!(formatter, "node '{node}' had not answered {step}")
            }
            PendingReading::Unanswered => write!(
                formatter,
                "the drain question to node '{node}' ended without an answer {step}"
            ),
        }
    }
}

/// What a paused domain's drain knows about one node's part.
#[derive(Debug, Clone)]
enum PausedPart {
    /// The node announced nothing since it was asked, as it does until it applies the pause.
    Awaited,
    /// The node's newest reading.
    Read(DomainDrainStatusEnvelope),
    /// The node's question ended without an answer, and is asked again once the node can answer.
    Unanswered,
}

impl PausedPart {
    fn pending(&self) -> PendingReading<DomainDrainStatusEnvelope> {
        match self {
            Self::Awaited => PendingReading::Unannounced,
            Self::Read(status) => PendingReading::Holds(status.clone()),
            Self::Unanswered => PendingReading::Unanswered,
        }
    }
}

/// Every node's part of a paused domain's drain, which each node's question updates.
type PausedParts = BTreeMap<ClusterNodeName, PausedPart>;

/// What a backup cut's drain knows about one node's part in the step it waits for.
#[derive(Debug, Clone)]
enum CutPart {
    /// The node announced nothing since it was asked.
    Awaited,
    /// The node's newest reading.
    Read(BackupDrainStatus),
    /// The node answered the step without admitted work.
    Answered,
    /// The node's question ended without an answer.
    Unanswered,
}

impl CutPart {
    /// Whether the node's newest reading shows no admitted work, which ends the quiet step once
    /// every node's does.
    fn is_quiet(&self) -> bool {
        matches!(self, Self::Read(status) if !status.holds_admitted_work())
    }

    /// What the coordinator knew of a node that had not reached `step` when the deadline passed,
    /// or nothing when the node had.
    fn pending(&self, step: BackupCutDrainStep) -> Option<PendingReading<BackupDrainStatus>> {
        match self {
            Self::Read(_) if step == BackupCutDrainStep::Quiet && self.is_quiet() => None,
            Self::Answered => None,
            Self::Awaited => Some(PendingReading::Unannounced),
            Self::Read(status) => Some(PendingReading::Holds(status.clone())),
            Self::Unanswered => Some(PendingReading::Unanswered),
        }
    }
}

/// Every node's part of a backup cut's drain step, which each node's question updates.
type CutParts = BTreeMap<ClusterNodeName, CutPart>;

/// How a step of a backup cut's drain that every node answered ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CutStepOutcome {
    /// Every node answered without admitted work.
    Quiet,
    /// A node answered with admitted work, or its question ended without an answer: the round
    /// starts again.
    Moved,
}

/// A node's question that ended without an answer.
struct EndedQuestion<'a> {
    node: &'a ClusterNodeName,
    unanswered: UnansweredDrain,
}

/// A node's answer to one step of a backup cut's drain, with the run of the node it reached.
struct CutStepAnswer<'a> {
    node: &'a ClusterNodeName,
    run: Option<u64>,
    answer: Result<BackupDrainStatus, UnansweredDrain>,
}

/// The drain's report of what `round` still waited for in a paused domain when the drain's ceiling
/// passed, beneath which the pending node's question report lies when that question ended without an
/// answer.
fn paused_drain_timeout(
    domain: &DomainName,
    round: PausedRound,
    parts: &PausedParts,
    mut unanswered: BTreeMap<&ClusterNodeName, Report<DrainAskError>>,
) -> Report<DomainAlterError> {
    let pending = parts.iter().find(|(_, part)| !round.is_done_by(part));
    let Some((node, part)) = pending else {
        return Report::new(DomainAlterError::QuiesceTimeout {
            outstanding: DrainOutstanding {
                domain: domain.clone(),
                pending: None,
            },
        });
    };
    let timeout = DomainAlterError::QuiesceTimeout {
        outstanding: DrainOutstanding {
            domain: domain.clone(),
            pending: Some(PendingPart {
                node: node.clone(),
                reading: part.pending(),
            }),
        },
    };
    match (part, unanswered.remove(node)) {
        (PausedPart::Unanswered, Some(report)) => report.change_context(timeout),
        _ => Report::new(timeout),
    }
}

/// The drain's report of the step of a backup cut that the cut's deadline ended, beneath which the
/// pending node's question report lies when that question ended without an answer.
fn cut_drain_timeout(
    domain: &DomainName,
    step: BackupCutDrainStep,
    parts: &CutParts,
    mut unanswered: BTreeMap<&ClusterNodeName, Report<DrainAskError>>,
) -> Report<DomainAlterError> {
    let mut pending = None;
    for (node, part) in parts {
        if let Some(reading) = part.pending(step) {
            pending = Some((node, reading));
            break;
        }
    }
    let Some((node, reading)) = pending else {
        return Report::new(DomainAlterError::BackupQuiesceTimeout {
            domain: domain.clone(),
            outstanding: CutOutstanding {
                step,
                pending: None,
            },
        });
    };
    let failed = matches!(reading, PendingReading::Unanswered);
    let timeout = DomainAlterError::BackupQuiesceTimeout {
        domain: domain.clone(),
        outstanding: CutOutstanding {
            step,
            pending: Some(PendingPart {
                node: node.clone(),
                reading,
            }),
        },
    };
    match unanswered.remove(node) {
        Some(report) if failed => report.change_context(timeout),
        _ => Report::new(timeout),
    }
}

/// What a node announces about its part of a backup cut's drain.
pub(in crate::application) fn backup_drain_status(
    status: &LocalDomainDrainStatus,
) -> BackupDrainStatus {
    use arch_into::ArchInto as _;

    BackupDrainStatus {
        admitting_ingestors: status.admitting_ingestors.arch_into(),
        active_generators: status.active_generators.arch_into(),
        admitted_acks: status.outstanding_acks.arch_into(),
        admitting_relays: status.admitting_relays.arch_into(),
        buffered_relay_batches: status.buffered_relay_batches.arch_into(),
        node_work_items: status.node_work_items.arch_into(),
        buffered_emitter_messages: status.buffered_emitter_messages.arch_into(),
        publishing_emitters: status.publishing_emitters.arch_into(),
        parked_required_waits: status.required_waits.arch_into(),
        force_flush_obligations: status.force_flush_obligations.arch_into(),
    }
}

/// What a command that found its domain paused by an alteration does next.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::application) enum PausedDomainRecovery {
    /// The pause was orphaned and is resumed, or the domain changed meanwhile: look again.
    Replan,
    /// The pause is not the command's to resume; the command keeps its paused-domain refusal.
    RetainRefusal,
}

pub(in crate::application) struct ResolvedDomainStart {
    pub(in crate::application) concrete_start: DomainStartPoint,
    pub(in crate::application) clock: DomainClockState,
}

impl SessionServiceImpl {
    /// The error this leader's consensus refuses a write with, before appending it, when a test
    /// build armed a model publication refusal of this kind. A lapsed lease is observed against the
    /// node's current tenure, as a refusal Raft returned would be. A saturated log is the node's own
    /// retained log cap exceeded by one byte once its retention admission wait has passed, which a
    /// test arms only on a node whose cap a log can exceed.
    #[cfg(feature = "testing")]
    pub(in crate::application) fn refused_write(
        &self,
        refusal: crate::fault_injection::ModelPublicationRefusalKind,
    ) -> ConsensusError {
        match refusal {
            crate::fault_injection::ModelPublicationRefusalKind::LapsedLease => {
                self.inner.consensus.lapsed_lease_refusal()
            }
            crate::fault_injection::ModelPublicationRefusalKind::SaturatedLog => {
                use meticulous::OptionExt as _;

                let retention = self.inner.consensus.raft_retention_policy();
                let cap = retention.retained_log_cap_bytes;
                let retained = cap.checked_add(1).assured(
                    "a test arms a saturated-log refusal only on a node whose retained log cap a \
                     log can exceed",
                );
                ConsensusError::LogRetentionSaturated {
                    retained,
                    cap,
                    waited: retention.retention_admission_timeout,
                }
            }
        }
    }

    pub(in crate::application) async fn apply_persistent_domain_creation(
        &self,
        if_not_exists: bool,
        existed_at_admission: bool,
        state: DomainState,
        mutation: Option<&DomainMutationLease>,
    ) -> CommandResult {
        if existed_at_admission {
            if !if_not_exists {
                return command_error(format!("domain '{}' already exists", state.id.as_str()));
            }
            return match self.apply_current_cluster_state().await {
                Ok(()) => match self.wait_for_authoritative_visibility().await {
                    Ok(()) => command_ok_already_existed(format!(
                        "domain '{}' already exists",
                        state.id.as_str()
                    )),
                    Err(error) => command_error(format!(
                        "domain '{}' exists, but authoritative visibility did not complete: \
                         {error}",
                        state.id.as_str()
                    )),
                },
                Err(error) => command_error(format!(
                    "domain '{}' exists, but its stopped state is not usable everywhere: {error:#}",
                    state.id.as_str()
                )),
            };
        }

        match self.inner.consensus.current_domain(&state.id).await {
            Some(current) if current != state => {
                return command_error(format!(
                    "domain '{}' changed while its creation was applying",
                    state.id.as_str()
                ));
            }
            Some(_) => {}
            None => {
                if let Err(error) = self
                    .inner
                    .consensus
                    .put_domain(state.clone(), mutation)
                    .await
                {
                    return self
                        .consensus_report_response(
                            &error,
                            format!("failed to create domain '{}'", state.id.as_str()),
                        )
                        .await;
                }
            }
        }
        if let Err(error) = self.apply_current_cluster_state().await {
            return command_error(format!(
                "created domain '{}', but its stopped state failed to become usable: {error:#}",
                state.id.as_str()
            ));
        }
        match self.wait_for_authoritative_visibility().await {
            Ok(()) => command_ok(format!("created domain '{}'", state.id.as_str())),
            Err(error) => command_error(format!(
                "created domain '{}', but authoritative visibility did not complete: {error}",
                state.id.as_str()
            )),
        }
    }

    /// Pauses `domain` for an alteration and drains it. The processors of `ending_processors`, whose
    /// state the alteration ends, send what they hold or what falls due in them during the drain,
    /// while the rest of the domain still carries it on.
    pub(in crate::application) async fn pause_and_drain_domain_for_alter(
        &self,
        domain: &DomainName,
        mutation: Option<&DomainMutationLease>,
        impact: Option<&TransactionStepImpactRecorder>,
        ending_processors: &[NodeRef],
    ) -> Result<Option<QuiescenceAttempt>, Report<DomainAlterError>> {
        self.pause_and_drain_domain(
            domain,
            mutation,
            impact,
            DomainDrainMode::Alteration {
                timeout: self.inner.runtime.domain_drain_timeout(),
                ending_processors,
            },
        )
        .await
    }

    pub(in crate::application) async fn pause_and_drain_domain(
        &self,
        domain: &DomainName,
        mutation: Option<&DomainMutationLease>,
        impact: Option<&TransactionStepImpactRecorder>,
        mode: DomainDrainMode<'_>,
    ) -> Result<Option<QuiescenceAttempt>, Report<DomainAlterError>> {
        let attempt = impact.map(|impact| {
            impact.request(nervix_models::PauseRequirement::Domain {
                domain: domain.clone(),
            })
        });
        if let Err(error) = self
            .inner
            .consensus
            .pause_domain(domain.clone(), mutation)
            .await
        {
            if let (Some(impact), Some(attempt)) = (impact, attempt) {
                let reason = ConsensusError::report_message(&error);
                if matches!(error.current_context(), ConsensusError::Conflict(_)) {
                    impact.fail(
                        attempt,
                        nervix_models::ImpactDiagnosticKind::Quiescence,
                        reason,
                    );
                } else {
                    impact.uncertain(
                        attempt,
                        nervix_models::ImpactDiagnosticKind::Quiescence,
                        reason,
                    );
                }
            }
            return Err(error.change_context(DomainAlterError::PauseDomain {
                domain: domain.clone(),
            }));
        }
        if let (Some(impact), Some(attempt)) = (impact, attempt) {
            impact.confirm(attempt);
        }

        #[cfg(feature = "testing")]
        if let DomainDrainMode::Backup { .. } = mode {
            self.inner
                .runtime
                .pause_backup_cut_if_armed(
                    domain,
                    crate::fault_injection::BackupCutBoundary::PauseCommitted,
                )
                .await;
        }

        // A backup cut's deadline does not cut the replicated pause short: a write abandoned after
        // it was proposed may still commit and leave the domain paused with nobody to resume it.
        // The deadline ends the pause's application instead, at one of its waits. The domain is
        // then resumed below and the cut refused, while every node goes on to apply the resume.
        let applied = self
            .apply_current_cluster_state_within(mode.application_bound())
            .await;
        if let Err(error) = applied {
            if let (Some(impact), Some(attempt)) = (impact, attempt) {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Quiescence,
                    format!("{error:#}"),
                );
            }
            let context = match error.current_context() {
                RuntimeError::ApplicationDeadline { .. } => DomainAlterError::BackupPauseTimeout {
                    domain: domain.clone(),
                },
                _ => DomainAlterError::StopIngestion {
                    domain: domain.clone(),
                },
            };
            let stopped = error.change_context(context);
            return Err(self
                .abort_domain_alter_pause(domain, mutation, impact.zip(attempt), stopped)
                .await);
        }

        let drained = match mode {
            DomainDrainMode::Alteration {
                timeout,
                ending_processors,
            } => {
                self.drain_domain_before_step(domain, timeout, ending_processors)
                    .await
            }
            DomainDrainMode::Backup { deadline } => {
                self.wait_for_backup_domain_drain(domain, deadline).await
            }
        };
        match drained {
            Ok(()) => Ok(attempt),
            Err(reason) => {
                if let (Some(impact), Some(attempt)) = (impact, attempt) {
                    impact.fail(
                        attempt,
                        nervix_models::ImpactDiagnosticKind::Quiescence,
                        format!("{reason:#}"),
                    );
                }
                Err(self
                    .abort_domain_alter_pause(domain, mutation, impact.zip(attempt), reason)
                    .await)
            }
        }
    }

    /// Drains a pause this transaction engaged for its current step before the coordinator that
    /// engaged it stopped. That coordinator may have stopped before its drain finished, and this
    /// node, a new leader among them, may not have installed the paused state yet. The processors of
    /// `ending_processors`, whose state the step ends, send what is left in them meanwhile.
    pub(in crate::application) async fn drain_adopted_domain_pause(
        &self,
        domain: &DomainName,
        ending_processors: &[NodeRef],
    ) -> Result<(), Report<DomainAlterError>> {
        self.apply_current_cluster_state()
            .await
            .change_context_lazy(|| DomainAlterError::StopIngestion {
                domain: domain.clone(),
            })?;
        self.drain_domain_before_step(
            domain,
            self.inner.runtime.domain_drain_timeout(),
            ending_processors,
        )
        .await
    }

    /// Drains the paused `domain` before the step that needs its pause changes anything, in the
    /// rounds that [`PausedDrainRounds`] decides, until nothing is in motion in the domain and
    /// nothing starts in it any more. The processors of `ending_processors`, whose state the step
    /// ends, send what is left in them meanwhile. A window and a WASM guest that go on keep what
    /// falls due in them until the domain runs on.
    async fn drain_domain_before_step(
        &self,
        domain: &DomainName,
        timeout: Duration,
        ending_processors: &[NodeRef],
    ) -> Result<(), Report<DomainAlterError>> {
        #[cfg(feature = "testing")]
        self.refuse_forced_domain_drain(
            domain,
            crate::fault_injection::PausedDomainDrain::BeforeStep,
        )
        .await?;
        let drain = self
            .begin_paused_drain(domain, timeout, ending_processors)
            .await?;
        let schedule = self.inner.consensus.current_schedule().await;
        let scheduled = schedule.domain(domain);
        let rounds = PausedDrainRounds::before_change(
            scheduled
                .iter()
                .flat_map(|scheduled| scheduled.schedule.nodes.keys()),
            ending_processors,
        );
        self.run_paused_drain(&drain, rounds).await
    }

    /// Drains the paused domain after the change that paused it applied, or while a new leader
    /// recovers it, when no processor's state is left to end.
    ///
    /// The change can be committed by then, so this waits for the outcome of every record alone: a
    /// failure here takes back a change that applied, and nothing beyond that outcome may cause one.
    pub(in crate::application) async fn wait_for_paused_domain_drain(
        &self,
        domain: &DomainName,
    ) -> Result<(), Report<DomainAlterError>> {
        let timeout = self.inner.runtime.domain_drain_timeout();
        let drain = self.begin_paused_drain(domain, timeout, &[]).await?;
        self.run_paused_drain(&drain, PausedDrainRounds::after_change())
            .await
    }

    /// Begins a drain of the paused domain on every live node, which has to end within `timeout`.
    async fn begin_paused_drain<'a>(
        &'a self,
        domain: &'a DomainName,
        timeout: Duration,
        ending_processors: &'a [NodeRef],
    ) -> Result<PausedDrain<'a>, Report<DomainAlterError>> {
        let mut nodes = self
            .inner
            .cluster
            .live_node_ids()
            .await
            .into_iter()
            .collect::<BTreeSet<_>>();
        nodes.insert(self.inner.consensus.local_node_id().clone());

        #[cfg(feature = "testing")]
        self.refuse_forced_domain_drain(domain, crate::fault_injection::PausedDomainDrain::Other)
            .await?;

        // Every caller applied the cluster state that paused the domain before it drains, so the
        // newest revision this node applied includes the pause. A node announces its part only
        // once it applied that revision too, never from a state older than the pause.
        let Some(revision) = self.inner.runtime.latest_applied_runtime_revision() else {
            return Err(Report::new(DomainAlterError::PauseUnapplied {
                domain: domain.clone(),
            }));
        };
        Ok(PausedDrain {
            coordinator: self.inner.consensus.local_node_id(),
            domain,
            nodes,
            revision,
            deadline: Instant::now() + timeout,
            ending_processors,
        })
    }

    /// Runs `drain` in the rounds that `rounds` decides, until the last of them ended.
    async fn run_paused_drain(
        &self,
        drain: &PausedDrain<'_>,
        mut rounds: PausedDrainRounds,
    ) -> Result<(), Report<DomainAlterError>> {
        let mut next = Some(rounds.first());
        while let Some(round) = next {
            nervix_primitives::task::consume_budget().await;
            let ended = self.run_paused_drain_round(drain, round).await?;
            next = rounds.after(ended);
        }
        Ok(())
    }

    /// Runs one round of a paused domain's drain. Each node is asked once, all at once, and
    /// announces its part as it changes, once it applied the state that paused the domain; the
    /// round ends when every node's newest reading shows nothing that it waits for. A node whose
    /// question ends without an answer is asked again once it can answer: when it returns, or when
    /// the run that failed ended. Otherwise only the drain's deadline ends the wait, or another node
    /// that leads: a step begins only for the leader, so the questions of its predecessor would wait
    /// for nothing.
    async fn run_paused_drain_round(
        &self,
        drain: &PausedDrain<'_>,
        round: PausedRound,
    ) -> Result<PausedRoundEnd, Report<DomainAlterError>> {
        let domain = drain.domain;
        let deadline = drain.deadline;
        let (parts, mut observed) = watch::channel(
            drain
                .nodes
                .iter()
                .map(|node| (node.clone(), PausedPart::Awaited))
                .collect::<PausedParts>(),
        );
        let parts = &parts;
        let mut questions = drain
            .nodes
            .iter()
            .map(|node| {
                self.ask_paused_domain_drain(node, drain.question(round), parts, AskAgain::Now)
            })
            .collect::<FuturesUnordered<_>>();
        let mut unanswered = BTreeMap::new();
        let ceiling = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the drain of a paused domain by its whole operation ceiling",
            sleep_until(deadline)
        );
        tokio::pin!(ceiling);
        let succession = self.wait_for_successor_of(drain.coordinator);
        tokio::pin!(succession);
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(ended) = round.end(&observed.borrow_and_update()) {
                return Ok(ended);
            }
            nervix_primitives::select! {
                biased;
                () = &mut ceiling => {
                    return Err(paused_drain_timeout(
                        domain,
                        round,
                        &observed.borrow(),
                        unanswered,
                    ));
                }
                observed_leadership = &mut succession => {
                    let lost = ConsensusError::LeadershipLost {
                        observed: observed_leadership,
                    };
                    return Err(Report::new(lost).change_context(
                        DomainAlterError::LeadershipPassedOn {
                            domain: domain.clone(),
                        },
                    ));
                }
                Some(EndedQuestion { node, unanswered: ended }) = questions.next(),
                    if !questions.is_empty() =>
                {
                    tracing::debug!(
                        domain = domain.as_str(), %node,
                        error = %format_args!("{:#}", ended.report),
                        "a paused domain's drain question ended without an answer"
                    );
                    parts.send_modify(|parts| {
                        parts.insert(node.clone(), PausedPart::Unanswered);
                    });
                    questions.push(self.ask_paused_domain_drain(
                        node,
                        drain.question(round),
                        parts,
                        ended.ask_again,
                    ));
                    unanswered.insert(node, ended.report).discarded(
                        "the node's newer unanswered question supersedes its earlier report",
                    );
                }
                _ = observed.changed() => {}
            }
        }
    }

    /// Refuses the `drain` this coordinator begins of the paused `domain` when a scenario forced it
    /// to time out. The domain's lease is read only while a forced timeout waits for or refuses a
    /// drain there.
    #[cfg(feature = "testing")]
    async fn refuse_forced_domain_drain(
        &self,
        domain: &DomainName,
        drain: crate::fault_injection::PausedDomainDrain,
    ) -> Result<(), Report<DomainAlterError>> {
        let faults = self.inner.runtime.fault_injection();
        if !faults.domain_drain_timeout_is_forced(domain) {
            return Ok(());
        }
        let lease = self.inner.consensus.current_domain_mutation(domain).await;
        let owner = lease
            .as_ref()
            .map(nervix_consensus::DomainMutationLease::owner);
        if !faults.take_forced_domain_drain_timeout(domain, owner, drain) {
            return Ok(());
        }
        Err(Report::new(DomainAlterError::QuiesceTimeout {
            outstanding: DrainOutstanding {
                domain: domain.clone(),
                pending: None,
            },
        }))
    }

    /// Asks `node`, once `ask_again` allows, to drain its part of the paused domain as `question`
    /// says, and records each reading it announces in `parts`. A standing question ends only
    /// without an answer.
    fn ask_paused_domain_drain<'a>(
        &'a self,
        node: &'a ClusterNodeName,
        question: PausedDrainQuestion<'a>,
        parts: &'a watch::Sender<PausedParts>,
        ask_again: AskAgain,
    ) -> BoxFuture<'a, EndedQuestion<'a>> {
        let PausedDrainQuestion {
            coordinator,
            domain,
            revision,
            step,
            ending_processors,
        } = question;
        Box::pin(async move {
            ask_again.wait(&self.inner.interconnect, node).await;
            parts.send_modify(|parts| {
                parts.insert(node.clone(), PausedPart::Awaited);
            });
            let announce = |status: DomainDrainStatusEnvelope| {
                #[cfg(feature = "testing")]
                if !status.is_drained() {
                    self.inner
                        .runtime
                        .fault_injection()
                        .record_pending_domain_drain(domain);
                }
                parts.send_modify(|parts| {
                    parts.insert(node.clone(), PausedPart::Read(status));
                });
            };
            if node == self.inner.consensus.local_node_id() {
                let Err(failure) = self
                    .answer_paused_domain_drain(
                        coordinator,
                        domain,
                        revision,
                        step,
                        ending_processors,
                        announce,
                    )
                    .await;
                return EndedQuestion {
                    node,
                    unanswered: UnansweredDrain::refused_here(node, failure),
                };
            }
            let asked = self
                .ask_peer_drain(
                    node,
                    |coordination| PausedDomainDrainRequest {
                        coordination,
                        domain: domain.clone(),
                        revision,
                        step,
                        ending_processors: ending_processors.to_vec(),
                    },
                    announce,
                )
                .await;
            let unanswered = match asked.answer {
                Ok(_) => UnansweredDrain::answered_standing(node, asked.run),
                Err(unanswered) => unanswered,
            };
            EndedQuestion { node, unanswered }
        })
    }

    /// Drains this node's part of a paused domain for `coordinator` once it applied `revision`,
    /// announcing each new reading to `progress` until the coordinator withdraws the question. First
    /// it puts the domain's units on the course that `step` gives them, those of `ending_processors`
    /// on the one of a unit that ends.
    ///
    /// It does so only once it observes `coordinator` leading. A leader that lost its leadership can
    /// go on asking until its operation ends, and its successor can have adopted the pause by then. A
    /// late step would put units to rest that the successor has run on, or the other way round.
    pub(in crate::application) async fn answer_paused_domain_drain(
        &self,
        coordinator: &ClusterNodeName,
        domain: &DomainName,
        revision: u64,
        step: PausedDrainStep,
        ending_processors: &[NodeRef],
        mut progress: impl FnMut(DomainDrainStatusEnvelope),
    ) -> Result<Infallible, RemoteOperationFailure> {
        let runtime = &self.inner.runtime;
        // The revision can take long to apply and the leadership can pass on meanwhile, so the
        // leadership is looked at last, right before the step begins.
        runtime.wait_until_applied(domain, revision).await;
        self.wait_for_leading_coordinator(coordinator, domain)
            .await?;
        match runtime
            .drain_paused_domain(domain, revision, step, ending_processors, |status| {
                progress(domain_drain_status_envelope(status));
            })
            .await {}
    }

    /// Drains the paused domain for a quiesced backup cut through the shutdown drain's
    /// admitted-work view, in rounds of three steps on every node the cut reaches, each step asked
    /// of every node at once. First every node announces its admitted work while it releases what
    /// it holds, until every node announces none. Then every node flushes to confirm that nothing
    /// still moves, and answers once its flush finished. Last, every node is looked at once more.
    /// Work a confirmation finds, or a node whose confirmation ends without an answer, starts a
    /// new round. Only the cut's `deadline` ends the wait, however much of its budget the pause's
    /// application spent.
    async fn wait_for_backup_domain_drain(
        &self,
        domain: &DomainName,
        deadline: Instant,
    ) -> Result<(), Report<DomainAlterError>> {
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_backup_cut_if_armed(domain, crate::fault_injection::BackupCutBoundary::Drain)
            .await;
        // Beside the live nodes, the drain observes every node the schedule assigns the domain's
        // work to, so a scheduled node that stops answering holds the round open instead of
        // leaving its admitted work unobserved.
        let schedule = self.inner.consensus.current_schedule().await;
        let reach = CutReach::of(schedule.domain(domain));
        let mut nodes = self.cut_live_nodes().await;
        nodes.extend(reach.executors().cloned());
        let ceiling = nervix_primitives::declare_timer!(
            deadline,
            "Bounds a backup cut's drain by the cut's deadline",
            sleep_until(deadline)
        );
        tokio::pin!(ceiling);
        let mut ask_again = BTreeMap::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            self.wait_for_quiet_cut(domain, &nodes, &mut ask_again, ceiling.as_mut())
                .await?;
            let confirmed = self
                .cut_step(
                    domain,
                    &nodes,
                    BackupCutDrainStep::Confirm,
                    &mut ask_again,
                    ceiling.as_mut(),
                )
                .await?;
            if confirmed == CutStepOutcome::Moved {
                continue;
            }
            let still_quiet = self
                .cut_step(
                    domain,
                    &nodes,
                    BackupCutDrainStep::StillQuiet,
                    &mut ask_again,
                    ceiling.as_mut(),
                )
                .await?;
            if still_quiet == CutStepOutcome::Quiet {
                return Ok(());
            }
        }
    }

    /// The quiet step of a backup cut's drain: every node announces its admitted work while it
    /// releases what it holds, until every node's newest reading shows none. A node whose
    /// question ends without an answer is asked again once it can answer, as a node that failed
    /// the previous round's confirmation is, after `ask_again`.
    async fn wait_for_quiet_cut(
        &self,
        domain: &DomainName,
        nodes: &BTreeSet<ClusterNodeName>,
        ask_again: &mut BTreeMap<ClusterNodeName, AskAgain>,
        mut ceiling: Pin<&mut impl Future<Output = ()>>,
    ) -> Result<(), Report<DomainAlterError>> {
        let step = BackupCutDrainStep::Quiet;
        let (parts, mut observed) = watch::channel(
            nodes
                .iter()
                .map(|node| (node.clone(), CutPart::Awaited))
                .collect::<CutParts>(),
        );
        let parts = &parts;
        let mut questions = FuturesUnordered::new();
        for node in nodes {
            let after = ask_again.remove(node).unwrap_or(AskAgain::Now);
            questions.push(self.ask_cut_step(node, domain, step, parts, after));
        }
        let mut unanswered = BTreeMap::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            if observed.borrow_and_update().values().all(CutPart::is_quiet) {
                return Ok(());
            }
            nervix_primitives::select! {
                biased;
                () = ceiling.as_mut() => {
                    return Err(cut_drain_timeout(domain, step, &observed.borrow(), unanswered));
                }
                Some(CutStepAnswer { node, run, answer }) = questions.next(),
                    if !questions.is_empty() =>
                {
                    let ended = match answer {
                        // A node never answers the standing step.
                        Ok(_) => UnansweredDrain::answered_standing(node, run),
                        Err(ended) => ended,
                    };
                    tracing::debug!(
                        domain = domain.as_str(), %node,
                        error = %format_args!("{:#}", ended.report),
                        "a backup cut's drain question ended without an answer"
                    );
                    parts.send_modify(|parts| {
                        parts.insert(node.clone(), CutPart::Unanswered);
                    });
                    questions.push(self.ask_cut_step(node, domain, step, parts, ended.ask_again));
                    unanswered.insert(node, ended.report).discarded(
                        "the node's newer unanswered question supersedes its earlier report",
                    );
                }
                _ = observed.changed() => {}
            }
        }
    }

    /// Asks every node one answered `step` of a backup cut's drain at once, and tells whether
    /// every node answered without admitted work. The first answer with admitted work, or the
    /// first question that ends without an answer, ends the step: the round starts again, and a
    /// node that failed is asked again after its own wait.
    async fn cut_step(
        &self,
        domain: &DomainName,
        nodes: &BTreeSet<ClusterNodeName>,
        step: BackupCutDrainStep,
        ask_again: &mut BTreeMap<ClusterNodeName, AskAgain>,
        mut ceiling: Pin<&mut impl Future<Output = ()>>,
    ) -> Result<CutStepOutcome, Report<DomainAlterError>> {
        let (parts, observed) = watch::channel(
            nodes
                .iter()
                .map(|node| (node.clone(), CutPart::Awaited))
                .collect::<CutParts>(),
        );
        let parts = &parts;
        let mut questions = nodes
            .iter()
            .map(|node| self.ask_cut_step(node, domain, step, parts, AskAgain::Now))
            .collect::<FuturesUnordered<_>>();
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                () = ceiling.as_mut() => {
                    return Err(cut_drain_timeout(domain, step, &observed.borrow(), BTreeMap::new()));
                }
                answered = questions.next() => match answered {
                    None => return Ok(CutStepOutcome::Quiet),
                    Some(CutStepAnswer { answer: Ok(status), .. })
                        if status.holds_admitted_work() =>
                    {
                        return Ok(CutStepOutcome::Moved);
                    }
                    Some(CutStepAnswer { node, answer: Ok(_), .. }) => {
                        parts.send_modify(|parts| {
                            parts.insert(node.clone(), CutPart::Answered);
                        });
                    }
                    Some(CutStepAnswer { node, answer: Err(ended), .. }) => {
                        tracing::debug!(
                            domain = domain.as_str(), %node,
                            error = %format_args!("{:#}", ended.report),
                            "a backup cut's confirmation ended without an answer"
                        );
                        ask_again.insert(node.clone(), ended.ask_again);
                        return Ok(CutStepOutcome::Moved);
                    }
                },
            }
        }
    }

    /// Asks `node`, once `ask_again` allows, the `step` of a backup cut's drain, and records each
    /// reading it announces in `parts`.
    fn ask_cut_step<'a>(
        &'a self,
        node: &'a ClusterNodeName,
        domain: &'a DomainName,
        step: BackupCutDrainStep,
        parts: &'a watch::Sender<CutParts>,
        ask_again: AskAgain,
    ) -> BoxFuture<'a, CutStepAnswer<'a>> {
        Box::pin(async move {
            ask_again.wait(&self.inner.interconnect, node).await;
            parts.send_modify(|parts| {
                parts.insert(node.clone(), CutPart::Awaited);
            });
            let announce = |status: BackupDrainStatus| {
                #[cfg(feature = "testing")]
                if status.holds_admitted_work() {
                    self.inner
                        .runtime
                        .fault_injection()
                        .record_pending_domain_drain(domain);
                }
                parts.send_modify(|parts| {
                    parts.insert(node.clone(), CutPart::Read(status));
                });
            };
            if node == self.inner.consensus.local_node_id() {
                let answer = self
                    .answer_backup_cut_drain(node, domain, step, announce)
                    .await
                    .map_err(|failure| UnansweredDrain::refused_here(node, failure));
                return CutStepAnswer {
                    node,
                    run: None,
                    answer,
                };
            }
            let asked = self
                .ask_peer_drain(
                    node,
                    |coordination| BackupCutDrainRequest {
                        coordination,
                        domain: domain.clone(),
                        step,
                    },
                    announce,
                )
                .await;
            CutStepAnswer {
                node,
                run: asked.run,
                answer: asked.answer,
            }
        })
    }

    /// Answers one step of a backup cut's drain on this node for `coordinator`, once this node
    /// observes it leading, announcing each new reading to `progress` meanwhile.
    pub(in crate::application) async fn answer_backup_cut_drain(
        &self,
        coordinator: &ClusterNodeName,
        domain: &DomainName,
        step: BackupCutDrainStep,
        mut progress: impl FnMut(BackupDrainStatus),
    ) -> Result<BackupDrainStatus, RemoteOperationFailure> {
        self.wait_for_leading_coordinator(coordinator, domain)
            .await?;
        let runtime = &self.inner.runtime;
        let announce = |status: LocalDomainDrainStatus| progress(backup_drain_status(&status));
        let status = match step {
            BackupCutDrainStep::Quiet => {
                match runtime.drain_domain_for_cut(domain, announce).await {}
            }
            BackupCutDrainStep::Confirm => runtime.confirm_domain_cut_flush(domain, announce).await,
            BackupCutDrainStep::StillQuiet => {
                runtime.settle_domain_cut_flushes(domain, announce).await
            }
        };
        Ok(backup_drain_status(&status))
    }

    async fn abort_domain_alter_pause(
        &self,
        domain: &DomainName,
        mutation: Option<&DomainMutationLease>,
        impact: Option<(&TransactionStepImpactRecorder, QuiescenceAttempt)>,
        reason: Report<DomainAlterError>,
    ) -> Report<DomainAlterError> {
        match self.resume_domain_after_alter(domain, mutation).await {
            Ok(()) => {
                if let Some((impact, attempt)) = impact {
                    impact.release(attempt);
                }
                reason
            }
            Err(resume_error) => {
                if let Some((impact, attempt)) = impact {
                    impact.fail(
                        attempt,
                        nervix_models::ImpactDiagnosticKind::Recovery,
                        format!("{resume_error:#}"),
                    );
                }
                let mut abandoned = reason;
                abandoned.extend_one(resume_error);
                abandoned.change_context(DomainAlterError::ResumeAfterAbandonedAlter {
                    domain: domain.clone(),
                })
            }
        }
    }

    pub(in crate::application) async fn resume_domain_after_alter(
        &self,
        domain: &DomainName,
        mutation: Option<&DomainMutationLease>,
    ) -> Result<(), Report<DomainAlterError>> {
        #[cfg(feature = "testing")]
        Box::pin(self.inner.runtime.pause_domain_resume_if_armed(
            self.inner.consensus.local_node_id(),
            domain,
            crate::fault_injection::DomainResumeBoundary::Proposal,
        ))
        .await;
        // A test build can make the leader refuse the release that follows a refused model step
        // publication, the same way it refused that publication: before appending it.
        #[cfg(feature = "testing")]
        if let Some(refusal) = self.inner.runtime.take_model_pause_release_refusal(domain) {
            return Err(Report::new(self.refused_write(refusal)).change_context(
                DomainAlterError::ResumeDomain {
                    domain: domain.clone(),
                },
            ));
        }
        let resumed = match self
            .inner
            .consensus
            .resume_domain(domain.clone(), mutation)
            .await
        {
            Ok(()) => Ok(()),
            Err(error) => {
                if let ConsensusError::Conflict(ConsensusConflict::LicensingStop { reason }) =
                    error.current_context()
                {
                    // The licensing stop gate closed while this operation held the domain paused,
                    // so the domain may not run again. Its pause ends in the licensing stop the
                    // leader would make once the lease is released, under this same lease, and
                    // the operation completes with the domain stopped until an operator starts it.
                    // The pause becomes the licensing stop's request, which drains what is
                    // still in motion and is forced at the fixed time after the expiry.
                    self.inner
                        .consensus
                        .request_domain_stop(
                            domain.clone(),
                            nervix_models::StopRequest::Licensing(*reason),
                            mutation,
                        )
                        .await
                        .change_context_lazy(|| DomainAlterError::LicensingStop {
                            domain: domain.clone(),
                        })
                } else {
                    Err(error.change_context(DomainAlterError::ResumeDomain {
                        domain: domain.clone(),
                    }))
                }
            }
        };
        #[cfg(feature = "testing")]
        if resumed.is_err() {
            Box::pin(self.inner.runtime.pause_domain_resume_if_armed(
                self.inner.consensus.local_node_id(),
                domain,
                crate::fault_injection::DomainResumeBoundary::Failure,
            ))
            .await;
        }
        resumed?;
        self.apply_current_cluster_state()
            .await
            .change_context_lazy(|| DomainAlterError::RestoreIngestion {
                domain: domain.clone(),
            })
    }

    pub(in crate::application) async fn resume_domain_after_alter_with_impact(
        &self,
        domain: &DomainName,
        mutation: Option<&DomainMutationLease>,
        impact: Option<(&TransactionStepImpactRecorder, QuiescenceAttempt)>,
    ) -> Result<(), Report<DomainAlterError>> {
        if let Err(error) = self.resume_domain_after_alter(domain, mutation).await {
            if let Some((impact, attempt)) = impact {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Recovery,
                    format!("{error:#}"),
                );
            }
            return Err(error);
        }
        if let Some((impact, attempt)) = impact {
            impact.release(attempt);
        }
        Ok(())
    }

    /// Publishes the pre-alteration Models and schedule again after a planned batch failed to reach
    /// the cluster or could not finish on it. Every quiesce level publishes them, since a
    /// publication whose outcome this node did not observe may have committed; only a domain-paused
    /// alteration additionally has to resume the domain.
    pub(in crate::application) async fn rollback_model_alteration(
        &self,
        domain: &DomainName,
        planned: crate::registry::PlannedMutations,
        classified_level: QuiesceLevel,
        mutation: Option<&DomainMutationLease>,
    ) -> Result<(), Report<DomainAlterError>> {
        self.publish_domain_schedule(domain, planned.restored_graph(), mutation)
            .await
            .map_err(|error| {
                Report::new(DomainAlterError::Rollback {
                    domain: domain.clone(),
                    reason: format!("old schedule restore failed: {error}"),
                })
            })?;
        if classified_level.requires_domain_pause() {
            self.resume_domain_after_alter(domain, mutation).await
        } else {
            Ok(())
        }
    }

    pub(in crate::application) async fn create_domain(
        &self,
        create: CreateStatement<CreateDomain>,
    ) -> CommandResult {
        if self
            .inner
            .consensus
            .current_domain(&create.id)
            .await
            .is_some()
        {
            if create.if_not_exists {
                return match self.apply_current_cluster_state().await {
                    Ok(()) => match self.wait_for_authoritative_visibility().await {
                        Ok(()) => command_ok_already_existed(format!(
                            "domain '{}' already exists",
                            create.id.as_str()
                        )),
                        Err(error) => command_error(format!(
                            "domain '{}' exists, but authoritative visibility did not complete: \
                             {error}",
                            create.id.as_str()
                        )),
                    },
                    Err(error) => command_error(format!(
                        "domain '{}' exists, but its stopped state is not usable everywhere: \
                         {error:#}",
                        create.id.as_str()
                    )),
                };
            }
            return command_error(format!("domain '{}' already exists", create.id.as_str()));
        }
        let create = create.body;
        let state = DomainState {
            id: create.id.clone(),
            config: create.config,
            labels: create.labels,
            status: DomainStatus::Stopped,
            start_version: 0,
            last_start: DomainStartPoint::Resume,
            clock: None,
            stop: None,
        };
        match self.inner.consensus.put_domain(state, None).await {
            Ok(()) => {
                if let Err(error) = self.apply_current_cluster_state().await {
                    return command_error(format!(
                        "created domain '{}', but its stopped state failed to become usable: \
                         {error:#}",
                        create.id.as_str()
                    ));
                }
                match self.wait_for_authoritative_visibility().await {
                    Ok(()) => command_ok(format!("created domain '{}'", create.id.as_str())),
                    Err(error) => command_error(format!(
                        "created domain '{}', but authoritative visibility did not complete: \
                         {error}",
                        create.id.as_str()
                    )),
                }
            }
            Err(error) => {
                self.consensus_report_response(
                    &error,
                    format!("failed to create domain '{}'", create.id.as_str()),
                )
                .await
            }
        }
    }

    /// Resumes the pause of `domain` an alteration left behind when no committing transaction and
    /// no alteration on this node owns it any more, under `mutation`, the mutation lease of the
    /// command that found the domain paused. Consensus checks the lease, the restore start gate,
    /// the licensing stop gate and the domain's committing transactions in the same applied
    /// revision.
    pub(in crate::application) async fn recover_paused_domain(
        &self,
        domain: &DomainName,
        mutation: Option<&DomainMutationLease>,
    ) -> Result<PausedDomainRecovery, Box<CommandResult>> {
        if self.inner.runtime.domain_alter_is_active(domain) {
            return Ok(PausedDomainRecovery::RetainRefusal);
        }
        let Some(mutation) = mutation else {
            return Ok(PausedDomainRecovery::RetainRefusal);
        };
        let recovered = self
            .inner
            .consensus
            .recover_orphaned_model_pause(domain.clone(), mutation)
            .await;
        match recovered {
            Ok(OrphanedPauseRecovery::Resumed) => {
                tracing::info!(domain = domain.as_str(), "resumed orphaned ALTER pause");
                if let Err(error) = self.apply_current_cluster_state().await {
                    return Err(Box::new(CommandResult::new(
                        CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::StillApplying),
                        format!(
                            "orphaned pause recovery is committed but runtime application is \
                             incomplete: {error:#}; retry with the same execution reference"
                        ),
                    )));
                }
                Ok(PausedDomainRecovery::Replan)
            }
            Ok(OrphanedPauseRecovery::Unchanged) => Ok(PausedDomainRecovery::Replan),
            Ok(OrphanedPauseRecovery::TransactionActive { transaction }) => {
                Err(Box::new(CommandResult::new(
                    CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::StillApplying),
                    format!(
                        "transaction '{transaction}' owns the domain pause; retry with the same \
                         execution reference"
                    ),
                )))
            }
            Err(error) => {
                // Neither gate lets the pause resume; the command keeps its paused-domain refusal.
                if let ConsensusError::Conflict(
                    ConsensusConflict::RestoreInstallation { .. }
                    | ConsensusConflict::LicensingStop { .. },
                ) = error.current_context()
                {
                    return Ok(PausedDomainRecovery::RetainRefusal);
                }
                let mut response = self
                    .consensus_error_response(error.current_context(), format!("{error:#}"))
                    .await;
                if let CommandDisposition::Failed = response.disposition {
                    // What clears the refusal decides when the leader resumes the command; a
                    // session sees it still applying either way.
                    let cause = match ApplyingRefusal::of_report(&error) {
                        Some(refusal) => OutcomeUnknownCause::WriteRefused(refusal),
                        None => OutcomeUnknownCause::StillApplying,
                    };
                    response.disposition = CommandDisposition::OutcomeUnknown(cause);
                    response.message.push_str(
                        "; orphaned pause recovery was not confirmed; retry with the same \
                         execution reference",
                    );
                }
                Err(Box::new(response))
            }
        }
    }

    pub(in crate::application) async fn resolve_domain_start(
        &self,
        domain_id: &DomainName,
        domain: &DomainState,
        requested_start: &DomainStartPoint,
    ) -> Result<ResolvedDomainStart, Report<TimestampError>> {
        let wall_started_at = current_timestamp();
        let (mut logical_start, time_rate) = requested_start.resolve_at(wall_started_at);
        if domain.config.pace.is_paced()
            && let DomainStartPoint::Resume = requested_start
            && let Ok(Some(resume_at)) = self.inner.runtime.current_paced_domain_time(domain_id)
        {
            logical_start = resume_at;
        }
        #[cfg(feature = "testing")]
        let wall_started_at = if domain.config.pace.is_paced()
            && let DomainStartPoint::Now { .. } | DomainStartPoint::At { .. } = requested_start
            && let Some(initial_elapsed) = self
                .inner
                .runtime
                .take_domain_clock_initial_elapsed(domain_id)
        {
            wall_started_at.checked_sub(initial_elapsed)?
        } else {
            wall_started_at
        };
        let concrete_start = match requested_start {
            DomainStartPoint::Resume => DomainStartPoint::Resume,
            DomainStartPoint::Now { .. } => DomainStartPoint::At {
                timestamp: logical_start,
                time_rate,
            },
            DomainStartPoint::At { .. } => requested_start.clone(),
        };
        Ok(ResolvedDomainStart {
            concrete_start,
            clock: DomainClockState::new(wall_started_at, logical_start, time_rate),
        })
    }
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    #[cfg(feature = "testing")]
    use nervix_consensus::{ConsensusError, ConsensusTestProbe, StorageBoundary};
    use nervix_interconnect::DomainRestEnvelope;
    use nervix_models::{DomainConfig, DomainPace};

    #[cfg(feature = "testing")]
    use super::super::test_fixtures::{
        build_test_service_with_fault_injection, build_test_service_with_probe,
    };
    use super::{
        super::test_fixtures::{TestService, build_test_service, named},
        *,
    };

    fn drain_domain() -> DomainName {
        named("draining")
    }

    fn paused_reading(outstanding_acks: u64) -> DomainDrainStatusEnvelope {
        DomainDrainStatusEnvelope {
            active_ingestors: 0,
            active_generators: 0,
            outstanding_acks,
            buffered_emitter_messages: 0,
            emitter_publishing: Vec::new(),
            rest: None,
        }
    }

    fn cut_reading(node_work_items: u64, force_flush_obligations: u64) -> BackupDrainStatus {
        BackupDrainStatus {
            admitting_ingestors: 0,
            active_generators: 0,
            admitted_acks: 0,
            admitting_relays: 0,
            buffered_relay_batches: 0,
            node_work_items,
            buffered_emitter_messages: 0,
            publishing_emitters: 0,
            parked_required_waits: 0,
            force_flush_obligations,
        }
    }

    /// A paused domain's drain that reaches its ceiling names the first node, in name order, whose
    /// newest reading has not drained, with what it last held.
    #[test]
    fn a_paused_drain_timeout_names_the_first_pending_node_with_what_it_held() {
        let parts = PausedParts::from([
            (
                named::<ClusterNodeName>("node-1"),
                PausedPart::Read(paused_reading(0)),
            ),
            (
                named::<ClusterNodeName>("node-2"),
                PausedPart::Read(paused_reading(2)),
            ),
            (named::<ClusterNodeName>("node-3"), PausedPart::Awaited),
        ]);
        let report = paused_drain_timeout(
            &drain_domain(),
            PausedRound::Release,
            &parts,
            BTreeMap::new(),
        );
        let DomainAlterError::QuiesceTimeout { outstanding } = report.current_context() else {
            panic!("the drain's ceiling is a quiesce timeout");
        };
        let pending = outstanding
            .pending
            .as_ref()
            .assured("a node had not drained");
        assert_eq!(pending.node, named::<ClusterNodeName>("node-2"));
        assert!(matches!(
            &pending.reading,
            PendingReading::Holds(status) if status.outstanding_acks == 2
        ));
        assert_eq!(
            report.current_context().to_string(),
            "timed out draining domain 'draining' on node 'node-2': 2 outstanding work item(s) \
             (ingestors=0, generators=0, acknowledgements=2, emitter_buffers=0)"
        );
    }

    /// While the domain's units rest, a node where a window or a guest still has something in hand is
    /// what the drain waits for, and the report counts that beside the rest.
    #[test]
    fn a_paused_drain_timeout_names_what_resting_units_still_have_in_hand() {
        let mut reading = paused_reading(0);
        reading.rest = Some(DomainRestEnvelope {
            unit_work: 3,
            waiting_record: false,
            new_rows: 12,
        });
        let parts = PausedParts::from([(
            named::<ClusterNodeName>("node-1"),
            PausedPart::Read(reading),
        )]);
        let report =
            paused_drain_timeout(&drain_domain(), PausedRound::Rest, &parts, BTreeMap::new());
        assert_eq!(
            report.current_context().to_string(),
            "timed out draining domain 'draining' on node 'node-1': 3 outstanding work item(s) \
             (ingestors=0, generators=0, acknowledgements=0, emitter_buffers=0, unit_work=3)"
        );
    }

    /// A node that announced nothing, as it does until it applied the pause, and a node whose
    /// question ended keep their own wording, and an ended question's report stays beneath.
    #[test]
    fn a_paused_drain_timeout_says_why_a_pending_node_announced_no_reading() {
        let unannounced =
            PausedParts::from([(named::<ClusterNodeName>("node-1"), PausedPart::Awaited)]);
        let report = paused_drain_timeout(
            &drain_domain(),
            PausedRound::Release,
            &unannounced,
            BTreeMap::new(),
        );
        assert_eq!(
            report.current_context().to_string(),
            "timed out draining domain 'draining': node 'node-1' announced nothing since it was \
             asked, as it does until it applies the pause"
        );

        let ended = named::<ClusterNodeName>("node-1");
        let unanswered = PausedParts::from([(ended.clone(), PausedPart::Unanswered)]);
        let failure = Report::new(DrainAskError::Unanswered {
            node: ended.clone(),
        });
        let report = paused_drain_timeout(
            &drain_domain(),
            PausedRound::Release,
            &unanswered,
            BTreeMap::from([(&ended, failure)]),
        );
        assert_eq!(
            report.current_context().to_string(),
            "timed out draining domain 'draining': the drain question to node 'node-1' ended \
             without an answer"
        );
        assert!(report.contains::<DrainAskError>());

        let drained = PausedParts::from([(ended, PausedPart::Read(paused_reading(0)))]);
        let report = paused_drain_timeout(
            &drain_domain(),
            PausedRound::Release,
            &drained,
            BTreeMap::new(),
        );
        assert_eq!(
            report.current_context().to_string(),
            "timed out draining domain 'draining'"
        );
    }

    /// A cut's drain that reaches its deadline names the step it was in and the first node that had
    /// not reached it: at the quiet step a node whose reading still holds work, and at an answered
    /// step a node that had not answered yet.
    #[test]
    fn a_cut_drain_timeout_names_its_step_and_the_first_node_short_of_it() {
        let quiet = CutParts::from([
            (
                named::<ClusterNodeName>("node-1"),
                CutPart::Read(cut_reading(0, 1)),
            ),
            (
                named::<ClusterNodeName>("node-2"),
                CutPart::Read(cut_reading(3, 0)),
            ),
        ]);
        let report = cut_drain_timeout(
            &drain_domain(),
            BackupCutDrainStep::Quiet,
            &quiet,
            BTreeMap::new(),
        );
        let rendered = report.current_context().to_string();
        assert!(
            rendered.starts_with(
                "timed out draining domain 'draining' for backup: node 'node-2' still held work \
                 while every node released its admitted work"
            ),
            "{rendered}"
        );
        assert!(rendered.contains("node_work_items=3"), "{rendered}");

        let confirming = CutParts::from([
            (named::<ClusterNodeName>("node-1"), CutPart::Answered),
            (named::<ClusterNodeName>("node-2"), CutPart::Awaited),
        ]);
        let report = cut_drain_timeout(
            &drain_domain(),
            BackupCutDrainStep::Confirm,
            &confirming,
            BTreeMap::new(),
        );
        assert_eq!(
            report.current_context().to_string(),
            "timed out draining domain 'draining' for backup: node 'node-2' had not answered \
             while every node flushed to confirm that nothing moved"
        );

        let ended = named::<ClusterNodeName>("node-1");
        let looked_at = CutParts::from([(ended.clone(), CutPart::Unanswered)]);
        let failure = Report::new(DrainAskError::Unanswered {
            node: ended.clone(),
        });
        let report = cut_drain_timeout(
            &drain_domain(),
            BackupCutDrainStep::StillQuiet,
            &looked_at,
            BTreeMap::from([(&ended, failure)]),
        );
        assert_eq!(
            report.current_context().to_string(),
            "timed out draining domain 'draining' for backup: the drain question to node 'node-1' \
             ended without an answer while every node was looked at after the confirming flush"
        );
        assert!(report.contains::<DrainAskError>());

        let answered = CutParts::from([(named::<ClusterNodeName>("node-1"), CutPart::Answered)]);
        let report = cut_drain_timeout(
            &drain_domain(),
            BackupCutDrainStep::StillQuiet,
            &answered,
            BTreeMap::new(),
        );
        assert_eq!(
            report.current_context().to_string(),
            "timed out draining domain 'draining' for backup: while every node was looked at \
             after the confirming flush"
        );
    }

    /// The node's view of a backup cut reports every count the shutdown drain's view reads.
    #[test]
    fn a_cut_reading_carries_every_count_of_the_node_view() {
        let mut status = LocalDomainDrainStatus::new(drain_domain());
        status.admitting_ingestors = 1;
        status.active_generators = 2;
        status.outstanding_acks = 3;
        status.admitting_relays = 4;
        status.buffered_relay_batches = 5;
        status.node_work_items = 6;
        status.buffered_emitter_messages = 7;
        status.publishing_emitters = 8;
        status.required_waits = 9;
        status.force_flush_obligations = 10;
        assert_eq!(
            backup_drain_status(&status),
            BackupDrainStatus {
                admitting_ingestors: 1,
                active_generators: 2,
                admitted_acks: 3,
                admitting_relays: 4,
                buffered_relay_batches: 5,
                node_work_items: 6,
                buffered_emitter_messages: 7,
                publishing_emitters: 8,
                parked_required_waits: 9,
                force_flush_obligations: 10,
            }
        );
    }

    /// A test build refuses a write for a saturated log as this node's consensus would: one byte
    /// past the retained log cap the node resolved, once its retention admission wait has passed.
    /// The fixture's consensus runs the default retention settings.
    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn an_injected_saturated_log_refusal_reports_the_nodes_retention_policy() {
        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let policy = nervix_consensus::RaftRetentionSettings::default()
            .policy(&nervix_consensus::RaftOperationSettings::default());

        let refusal = service
            .refused_write(crate::fault_injection::ModelPublicationRefusalKind::SaturatedLog);

        let ConsensusError::LogRetentionSaturated {
            retained,
            cap,
            waited,
        } = refusal
        else {
            panic!("a saturated log refuses the write as a saturated log: {refusal:?}");
        };
        assert_eq!(cap, policy.retained_log_cap_bytes);
        assert_eq!(Some(retained), cap.checked_add(1));
        assert_eq!(waited, policy.retention_admission_timeout);

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    /// A leader that lost its leadership can ask for a step of a paused domain's drain after its
    /// successor began one of its own. Its step waits until this node sees it leading, which it does
    /// not again, so the units stay on the course that the successor's step gave them.
    #[nervix_primitives::test]
    async fn a_step_of_a_paused_drain_begins_only_for_the_node_that_leads() {
        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = named::<DomainName>("default");
        let leading = service.inner.consensus.local_node_id().clone();
        let deposed = named::<ClusterNodeName>("former_leader");
        service
            .apply_current_cluster_state()
            .await
            .assured("the fixture's only node applies its committed state");
        let revision = service
            .inner
            .runtime
            .latest_applied_runtime_revision()
            .assured("the node applied its committed state above");
        let (late, late_readings) = watch::channel(None);
        let late_question = service.answer_paused_domain_drain(
            &deposed,
            &domain,
            revision,
            PausedDrainStep::Rest,
            &[],
            |status| {
                late.send_replace(Some(status));
            },
        );
        let (announced, mut readings) = watch::channel(None);
        let question = service.answer_paused_domain_drain(
            &leading,
            &domain,
            revision,
            PausedDrainStep::Release,
            &[],
            |status| {
                announced.send_replace(Some(status));
            },
        );
        // The late question comes first at every turn, so it had every chance to begin its step by
        // the time the leader's question announced a reading.
        nervix_primitives::select! {
            biased;
            ended = late_question => {
                panic!("a question that waits for its coordinator to lead ended: {ended:?}");
            }
            ended = question => {
                panic!("the leader's standing question ended: {ended:?}");
            }
            reading = readings.wait_for(Option::is_some) => {
                reading.assured("the leader's question keeps its announcing sender");
            }
        }
        assert!(
            late_readings.borrow().is_none(),
            "the step of a node that does not lead has not begun"
        );

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    /// A step begins only for the node that leads. So the drain of a leader that another node
    /// succeeded has nothing left to wait for, and ends with the error that sends the statement to
    /// the new leader.
    #[nervix_primitives::test]
    async fn a_paused_drain_ends_once_another_node_leads() {
        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = named::<DomainName>("default");
        let leading = service.inner.consensus.local_node_id().clone();
        let former = named::<ClusterNodeName>("former_leader");
        service
            .apply_current_cluster_state()
            .await
            .assured("the fixture's only node applies its committed state");
        let drain = PausedDrain {
            coordinator: &former,
            domain: &domain,
            nodes: BTreeSet::from([leading.clone()]),
            revision: service
                .inner
                .runtime
                .latest_applied_runtime_revision()
                .assured("the node applied its committed state above"),
            deadline: Instant::now() + service.inner.runtime.domain_drain_timeout(),
            ending_processors: &[],
        };
        let Err(error) = service
            .run_paused_drain_round(&drain, PausedRound::Release)
            .await
        else {
            panic!("no node answers a coordinator that does not lead");
        };
        assert!(
            matches!(
                error.current_context(),
                DomainAlterError::LeadershipPassedOn { domain: drained } if drained == &domain
            ),
            "the drain ends with its leadership, not at its deadline: {error:#}"
        );
        let Some(ConsensusError::LeadershipLost { observed }) =
            error.downcast_ref::<ConsensusError>()
        else {
            panic!("the report names what the node observed of the leadership: {error:#}");
        };
        assert_eq!(observed.leader(), Some(&leading));

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn pause_domain_storage_failure_retains_typed_cause_and_running_state() {
        let probe = ConsensusTestProbe::default();
        let TestService {
            service,
            registry,
            path,
        } = build_test_service_with_probe(true, probe.clone()).await;
        let domain = DomainName::parse("default").assured("the test domain name is valid");
        service.test_start_domain("default").await;
        probe.storage_fault().fail_next(
            "pause-domain:default".to_string(),
            StorageBoundary::BeforeCommit,
        );
        let error = service
            .pause_and_drain_domain_for_alter(&domain, None, None, &[])
            .await
            .err()
            .expect("a failed durable pause must be reported");
        assert!(matches!(
            error.downcast_ref::<ConsensusError>(),
            Some(ConsensusError::Storage | ConsensusError::RaftStorage)
        ));
        assert!(error.to_string().contains("failed to pause domain"));
        assert!(matches!(
            service
                .inner
                .consensus
                .current_domain(&domain)
                .await
                .map(|state| state.status),
            Some(DomainStatus::Running)
        ));

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn stop_domain_storage_failure_preserves_running_state() {
        let probe = ConsensusTestProbe::default();
        let TestService {
            service,
            registry,
            path,
        } = build_test_service_with_probe(true, probe.clone()).await;
        let domain = DomainName::parse("default").assured("the test domain name is valid");
        service.test_start_domain("default").await;

        probe.storage_fault().fail_next(
            "request-domain-stop:default".to_string(),
            StorageBoundary::BeforeCommit,
        );
        let request = nervix_models::StopRequest::Operator {
            reference: nervix_models::CommandExecutionReference::parse("stop-default")
                .assured("the test reference is a valid literal"),
            request: nervix_models::OperatorStopRequest {
                requested_at: nervix_models::Timestamp::from_unix_nanos(1),
                limit: None,
            },
        };
        let stop = service
            .inner
            .consensus
            .request_domain_stop(domain.clone(), request, None)
            .await;
        let error = stop.expect_err("a stop request whose write fails is reported");
        assert!(
            matches!(
                error.current_context(),
                ConsensusError::Storage | ConsensusError::RaftStorage
            ),
            "{error:?}"
        );
        assert!(matches!(
            service
                .inner
                .consensus
                .current_domain(&domain)
                .await
                .map(|state| state.status),
            Some(DomainStatus::Running)
        ));

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn create_domain_storage_failure_keeps_domain_absent() {
        let probe = ConsensusTestProbe::default();
        let TestService {
            service,
            registry,
            path,
        } = build_test_service_with_probe(false, probe.clone()).await;
        let domain = DomainName::parse("failed_domain").assured("the test domain name is valid");
        probe.storage_fault().fail_next(
            "put-domain:failed_domain".to_string(),
            StorageBoundary::BeforeCommit,
        );

        let result = service
            .create_domain(CreateStatement::new(
                CreateDomain {
                    labels: nervix_models::EntityLabels::default(),
                    id: domain.clone(),
                    config: DomainConfig {
                        pace: DomainPace::Unpaced,
                    },
                },
                false,
            ))
            .await;
        assert!(!result.succeeded(), "{result:?}");
        assert!(result.message.contains("consensus storage"), "{result:?}");
        assert!(
            service
                .inner
                .consensus
                .current_domain(&domain)
                .await
                .is_none()
        );

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[nervix_primitives::test]
    async fn create_domain_if_not_exists_returns_already_existed() {
        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;

        let first = service
            .create_domain(CreateStatement::new(
                CreateDomain {
                    labels: nervix_models::EntityLabels::default(),
                    id: DomainName::parse("prod").expect("valid domain"),
                    config: DomainConfig {
                        pace: DomainPace::Unpaced,
                    },
                },
                false,
            ))
            .await;
        assert!(first.succeeded());
        assert!(!first.found_existing());

        let duplicate = service
            .create_domain(CreateStatement::new(
                CreateDomain {
                    labels: nervix_models::EntityLabels::default(),
                    id: DomainName::parse("prod").expect("valid domain"),
                    config: DomainConfig {
                        pace: DomainPace::Unpaced,
                    },
                },
                true,
            ))
            .await;
        assert!(duplicate.succeeded());
        assert!(duplicate.found_existing());
        assert!(duplicate.message.contains("already exists"));

        let _ = std::fs::remove_dir_all(&path);
    }

    #[nervix_primitives::test]
    async fn admitted_domain_creation_resumes_after_its_domain_record_exists() {
        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;
        let state = DomainState {
            labels: nervix_models::EntityLabels::default(),
            id: DomainName::parse("resumed")
                .assured("the test domain is an identifier-shaped literal"),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Stopped,
            start_version: 0,
            last_start: DomainStartPoint::Resume,
            clock: None,
            stop: None,
        };

        let first = service
            .apply_persistent_domain_creation(false, false, state.clone(), None)
            .await;
        assert!(first.succeeded(), "{first:?}");
        let resumed = service
            .apply_persistent_domain_creation(false, false, state, None)
            .await;
        assert_eq!(resumed, first);

        let _ = std::fs::remove_dir_all(&path);
    }

    #[test]
    fn only_a_backup_cut_bounds_its_pause_application_by_its_deadline() {
        let deadline = Instant::now();
        assert_eq!(
            DomainDrainMode::Alteration {
                timeout: Duration::from_secs(30),
                ending_processors: &[],
            }
            .application_bound(),
            ApplicationBound::ClusterBudget
        );
        assert_eq!(
            DomainDrainMode::Backup { deadline }.application_bound(),
            ApplicationBound::Deadline(deadline)
        );
    }

    /// Starts the default domain of a service whose runtime consults `faults`.
    #[cfg(feature = "testing")]
    async fn running_default_domain(faults: &crate::FaultInjection) -> (TestService, DomainName) {
        let test_service = build_test_service_with_fault_injection(true, faults.clone()).await;
        let domain = DomainName::parse("default").assured("the test domain name is valid");
        test_service.service.test_start_domain("default").await;
        (test_service, domain)
    }

    /// The domain's committed status.
    #[cfg(feature = "testing")]
    async fn committed_status(service: &SessionServiceImpl, domain: &DomainName) -> DomainStatus {
        let state = service
            .inner
            .consensus
            .current_domain(domain)
            .await
            .assured("the test domain exists");
        state.status
    }

    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn a_backup_pause_that_commits_after_its_deadline_is_resumed_before_any_installation() {
        let faults = crate::FaultInjection::default();
        let (
            TestService {
                service,
                registry,
                path,
            },
            domain,
        ) = running_default_domain(&faults).await;

        // The deadline has passed before the pause commits, so the cut waits for no application.
        let deadline = Instant::now();
        let error = service
            .pause_and_drain_domain(&domain, None, None, DomainDrainMode::Backup { deadline })
            .await
            .err()
            .assured("a pause applied after its cut's deadline is refused");
        let DomainAlterError::BackupPauseTimeout { domain: refused } = error.current_context()
        else {
            panic!("the cut's deadline ended its pause's application: {error:#}");
        };
        assert_eq!(refused, &domain);
        let Some(RuntimeError::ApplicationDeadline { wait }) = error.downcast_ref::<RuntimeError>()
        else {
            panic!("the wait the deadline ended remains beneath: {error:#}");
        };
        assert_eq!(*wait, crate::runtime::ApplicationWait::Installation);
        assert!(matches!(
            committed_status(&service, &domain).await,
            DomainStatus::Running
        ));

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn a_backup_pause_application_held_past_its_deadline_ends_there_and_the_domain_resumes() {
        let faults = crate::FaultInjection::default();
        let (
            TestService {
                service,
                registry,
                path,
            },
            domain,
        ) = running_default_domain(&faults).await;
        // The gate holds every wait for a revision that pauses the domain until it is released, so
        // the cluster never applies the cut's pause and only the cut's deadline ends the wait.
        faults.pause_backup_cut_on(
            domain.clone(),
            crate::fault_injection::BackupCutBoundary::PauseApplication,
        );

        let deadline = Instant::now() + Duration::from_secs(1);
        let error = service
            .pause_and_drain_domain(&domain, None, None, DomainDrainMode::Backup { deadline })
            .await
            .err()
            .assured("a pause the cluster does not apply by the cut's deadline is refused");
        let DomainAlterError::BackupPauseTimeout { domain: refused } = error.current_context()
        else {
            panic!("the cut's deadline ended its pause's application: {error:#}");
        };
        assert_eq!(refused, &domain);
        assert!(
            matches!(
                error.downcast_ref::<RuntimeError>(),
                Some(RuntimeError::ApplicationDeadline { .. })
            ),
            "the wait the deadline ended remains beneath: {error:#}"
        );
        // The resume applied while the gate still holds any wait for the paused revision.
        assert!(matches!(
            committed_status(&service, &domain).await,
            DomainStatus::Running
        ));
        assert_eq!(faults.release_all_backup_cut_pauses(), 1);

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}
