//! The licensing stop gate's effects outside consensus: the leader's stops and gate notices.
//!
//! Layer: control plane.
//! - **Owns.** Stopping every running domain with the licensing cause while the committed gate is
//!   closed, and announcing the gate's closing and lifting to this node's sessions.
//! - **Depends on.** Committed licensing and domain observations, the domain stop path and the
//!   session event bus.
//! - **Must not know.** Signed documents, service requests, policy grants or graph execution.

use std::future::{Future, pending};

use nervix_client_wire::NoticeKind;
use nervix_models::{DomainStatus, LicensingStopReason};
use nervix_primitives::sync::{CancellationToken, watch};

use super::proposal_wait::ProposalWait;
use crate::{application::session_service::SessionServiceImpl, runtime::RuntimeError};

#[cfg(all(test, feature = "shuttle"))]
#[path = "stop_gate_shuttle_tests.rs"]
mod shuttle_tests;

#[derive(Default, PartialEq, Eq)]
enum StopApplication {
    #[default]
    Idle,
    Ready,
    /// A required node has yet to prepare or activate the revision.
    Participants,
    /// The local installation owner keeps trying and reports when it makes progress.
    LocalRecovery,
}

impl StopApplication {
    fn recover_after(error: &RuntimeError) -> Self {
        match error {
            RuntimeError::RuntimeRevisionPreparation { .. }
            | RuntimeError::RuntimeRevisionReadiness { .. }
            | RuntimeError::RuntimeRevisionFailed { .. } => Self::Participants,
            _ => Self::LocalRecovery,
        }
    }

    fn waits_for_progress(&self) -> bool {
        matches!(self, Self::Participants | Self::LocalRecovery)
    }

    fn cluster_changed(&mut self) {
        if *self == Self::Participants {
            *self = Self::Ready;
        }
    }
}

#[derive(Default)]
struct StopWork {
    application: StopApplication,
    proposal: Option<ProposalWait>,
}

enum StopInput {
    Applied,
    Progress,
    Closed,
}

async fn wait_for_stop_input(
    applied: &mut watch::Receiver<u64>,
    progress: impl Future<Output = ()>,
    waiting_for_progress: bool,
) -> StopInput {
    nervix_primitives::select! {
        changed = applied.changed() => match changed {
            Ok(()) => StopInput::Applied,
            Err(_) => StopInput::Closed,
        },
        () = progress, if waiting_for_progress => StopInput::Progress,
    }
}

/// Runs on every node. Each node announces the gate's transitions to its own sessions, because
/// the gate is a committed fact every node applies at the same index; only the leader stops
/// domains, through the ordinary stop command carrying the licensing cause.
pub(in crate::application) async fn run(service: SessionServiceImpl, shutdown: CancellationToken) {
    let consensus = &service.inner.consensus;
    let observer = consensus.observer();
    let mut applied = observer.subscribe_applied();
    let mut topology = observer.subscribe_topology();
    let mut progress = service.inner.application_progress.observer();
    let mut availability = service.inner.cluster.subscribe_state_changes().await;
    // The gate a node finds when it starts is its baseline; only later transitions are announced.
    let mut announced = service.committed_licensing_stop();
    let mut tenure = None;
    let mut work = StopWork::default();
    loop {
        nervix_primitives::task::consume_budget().await;
        applied.mark_unchanged();
        let availability_changed = availability.wait_for_change_or_next_unavailability();
        let gate = service.committed_licensing_stop();
        let gate_changed = gate != announced;
        if gate_changed {
            announce(&service, gate);
            announced = gate;
        }
        let current = consensus
            .current_leader_tenure()
            .filter(|tenure| tenure.leader_id() == observer.local_node_id());
        if gate_changed || current != tenure {
            tenure = current;
            work = StopWork::default();
        }
        if tenure.is_some()
            && let Some(reason) = gate
        {
            if work.proposal.is_none() {
                service.request_licensing_stops(reason, &mut work).await;
            }
            if work.application == StopApplication::Ready {
                progress.observe();
                work.application = apply_licensing_stops(&service).await;
            }
        }
        let write_ready = async {
            match &work.proposal {
                Some(wait) => wait.ready(consensus).await,
                None => pending().await,
            }
        };
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            input = wait_for_stop_input(&mut applied, progress.changed(), work.application.waits_for_progress()) => {
                match input {
                    StopInput::Applied => work.application.cluster_changed(),
                    StopInput::Progress => work.application = StopApplication::Ready,
                    StopInput::Closed => break,
                }
            },
            changed = topology.changed() => {
                if !changed { break; }
                work.application.cluster_changed();
            },
            () = availability_changed, if work.application == StopApplication::Participants => {
                work.application = StopApplication::Ready;
            },
            ready = write_ready => {
                work.proposal = if ready { None } else { Some(ProposalWait::Leadership) };
            },
        }
    }
}

async fn apply_licensing_stops(service: &SessionServiceImpl) -> StopApplication {
    match service.apply_current_cluster_state().await {
        Ok(()) => StopApplication::Idle,
        Err(error) => {
            tracing::warn!(
                error = %format_args!("{error:#}"),
                "waiting for a committed licensing stop to be applied"
            );
            StopApplication::recover_after(error.current_context())
        }
    }
}

fn announce(service: &SessionServiceImpl, gate: Option<LicensingStopReason>) {
    match gate {
        Some(reason) => {
            tracing::info!(%reason, "licensing stop gate closed");
            service.inner.events.relay_error(
                NoticeKind::Licensing,
                format!(
                    "Processing stopped: {reason}. Data and administrative access remain; \
                     activate a new license, then START the stopped domains."
                ),
            );
        }
        None => {
            tracing::info!("licensing stop gate lifted");
            service.inner.events.relay_info(
                NoticeKind::Licensing,
                "Processing may resume: a new activation lifted the licensing stop. Domains it \
                 stopped stay stopped until START."
                    .to_owned(),
            );
        }
    }
}

impl SessionServiceImpl {
    /// The committed stop gate (specification §10.7), read from consensus rather than from the
    /// published policy, so it is current for the applied index that woke the caller.
    pub(in crate::application) fn committed_licensing_stop(&self) -> Option<LicensingStopReason> {
        let snapshot = self.inner.consensus.observer().licensing_snapshot();
        let initialized = snapshot.initialized?;
        initialized.record.processing_stop()
    }

    /// Makes the stop request for each eligible domain. An applied release wakes a domain
    /// held by another execution. The runtime applies the newest committed revision for the
    /// requests that committed, including any that joined stops already underway.
    async fn request_licensing_stops(&self, reason: LicensingStopReason, work: &mut StopWork) {
        let domains = self.inner.consensus.observer().current_domains().await;
        for (domain, state) in domains {
            nervix_primitives::task::consume_budget().await;
            let stopping = state.stopping();
            if state.status == DomainStatus::Stopped
                || stopping.is_some_and(|stop| stop.licensing.is_some())
            {
                continue;
            }
            if stopping.is_none()
                && self
                    .inner
                    .consensus
                    .current_domain_mutation(&domain)
                    .await
                    .is_some()
            {
                tracing::debug!(
                    domain = domain.as_str(),
                    "licensing stop waits for the domain's mutation lease"
                );
                continue;
            }
            let consensus = &self.inner.consensus;
            let attempted_under = consensus.current_writable_tenure();
            match consensus
                .request_domain_stop(
                    domain.clone(),
                    nervix_models::StopRequest::Licensing(reason),
                    None,
                )
                .await
            {
                Ok(()) => {
                    work.application = StopApplication::Ready;
                    tracing::info!(domain = domain.as_str(), %reason, "domain licensing stop committed");
                }
                Err(error) => {
                    tracing::warn!(
                        domain = domain.as_str(),
                        error = %format_args!("{error:#}"),
                        "domain licensing stop request could not commit"
                    );
                    if let Some(wait) =
                        ProposalWait::after_refusal(error.current_context(), attempted_under)
                    {
                        work.proposal = Some(wait);
                        break;
                    }
                }
            }
        }
    }
}
