//! `SYNC`: has the state of a running domain saved, and copied to its replicas, at once.
//!
//! Layer: control plane.
//! - **Owns.** Refusing a `SYNC` that can never succeed, running one from its admission to its
//!   answer on the leader, calling one off, and describing those that run.
//! - **Depends on.** Committed domain state, the runtime's saves and copies of a unit, and the drain
//!   exchange that carries the questions between servers.
//! - **Must not know.** How a session parses or returns statements, or how a save or a copy is
//!   written.
//!
//! A `SYNC` adds no way of its own to save or copy state. The leader asks the server of every
//! partition for it. That server has the tasks that save the partition anyway do it now, and asks
//! each replica to say once it holds what was saved. Every question stands until it is withdrawn, so
//! a server that moves, restarts or waits is followed without a limit.
//!
//! Nothing of a `SYNC` is stored. What was saved stays saved however the statement ends, and running
//! it again is safe, so there is nothing a later leader would have to finish.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

mod answer;
mod coverage;
mod interconnect;
mod registry;
mod run;

use meticulous::ResultExt as _;
use nervix_models::{
    CommandExecutionReference, DomainName, DomainStatus, OperationResolution, SyncDomain,
    SyncEnding, SyncReport,
};
use tracing::info;

use self::run::{SyncBasis, WatchedDomain};
pub(in crate::application) use self::{
    answer::LEADERSHIP_WAIT,
    registry::{DomainSyncs, RunningOperations, RunningSync},
};
use super::{
    command_result::CommandResult,
    domain_clock::current_timestamp,
    model_mutation::{command_error, command_ok},
    session::admission::{CancelledBeforeAdmission, RequestAdmission},
    session_service::SessionServiceImpl,
};

/// A `SYNC` as a session sent it.
pub(in crate::application) struct SyncCommand<'a> {
    /// The execution reference of the request, which is the id of the operation that waits.
    pub(in crate::application) reference: &'a CommandExecutionReference,
    /// The text of the request, which a redirect to the leader repeats.
    pub(in crate::application) query: &'a str,
    pub(in crate::application) domain: Option<&'a DomainName>,
    pub(in crate::application) sync: SyncDomain,
}

impl SessionServiceImpl {
    /// Executes a `SYNC` that a session sent outside a transaction, and answers once it ended.
    pub(in crate::application) async fn execute_sync(
        &self,
        command: SyncCommand<'_>,
        admission: &RequestAdmission,
    ) -> Result<CommandResult, CancelledBeforeAdmission> {
        let Some(domain) = command.domain else {
            return Ok(command_error("no active domain selected".to_string()));
        };
        let basis = match self.prepare_sync(domain, &command).await {
            Ok(basis) => basis,
            Err(refusal) => return Ok(*refusal),
        };
        admission.admit_answering()?;
        let running = RunningSync::new(
            command.reference.clone(),
            domain.clone(),
            command.sync.level,
            current_timestamp(),
            command.sync.cancel_after,
        );
        let running = self.inner.domain_syncs.register(running);
        let report = self.run_sync(&running, basis, admission).await;
        drop(running);
        log_ended(command.reference, &report);
        let text = answer::ended_text(&report);
        let result = if report.ending.is_reached() {
            command_ok(text)
        } else {
            command_error(text)
        };
        Ok(CommandResult {
            sync_report: Some(Box::new(report)),
            ..result
        })
    }

    /// What `command` runs on, or the answer that refuses it at once.
    async fn prepare_sync(
        &self,
        domain: &DomainName,
        command: &SyncCommand<'_>,
    ) -> Result<SyncBasis, Box<CommandResult>> {
        let refuse = |message: String| Box::new(command_error(message));
        let leader = self.inner.consensus.current_leader().await;
        if leader.as_ref() != Some(self.inner.consensus.local_node_id()) {
            // The answer names the leader, which the client then sends the statement to.
            let answer = self.not_leader_response(command.query, leader.into()).await;
            return Err(Box::new(answer));
        }
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_command_admission_if_armed(self.inner.consensus.local_node_id())
            .await;
        // A new leader may not have applied yet what the one before it committed. Without that it
        // could miss a graph node, or a server that a partition moved to.
        let tenure = match self.inner.consensus.caught_up_tenure().await {
            Ok(tenure) => tenure,
            Err(error) => {
                let operation = format!("failed to sync domain '{}'", domain.as_str());
                let answer = self.consensus_report_response(&error, operation).await;
                return Err(Box::new(answer));
            }
        };
        let mut commits = WatchedDomain::new(
            self.inner.consensus.observer(),
            self.inner.prepared_takeovers.watch(),
            domain.clone(),
        );
        let Some(requested) = commits.read() else {
            return Err(refuse(format!(
                "domain '{}' does not exist",
                domain.as_str()
            )));
        };
        let standing = match requested.committed.state.status {
            DomainStatus::Running | DomainStatus::Paused => None,
            DomainStatus::Stopping => Some("is stopping"),
            DomainStatus::Stopped => Some("is not running"),
        };
        if let Some(standing) = standing {
            return Err(refuse(format!(
                "domain '{}' {standing}: SYNC saves what a running domain holds",
                domain.as_str()
            )));
        }
        let kept = u32::try_from(self.cluster_parameters().replica_count())
            .assured("the replica count is a cluster parameter bounded to u32");
        let level = match command.sync.level.of_each_partition(kept) {
            Ok(level) => level,
            Err(error) => return Err(refuse(error.to_string())),
        };
        Ok(SyncBasis {
            level,
            requested,
            commits,
            tenure,
        })
    }

    /// Ends the wait of the sync that runs under `operation`, if one does: `CANCEL` calls it off,
    /// and `ENFORCE` is refused. Without such a sync there is no answer here.
    pub(in crate::application) fn resolve_sync(
        &self,
        operation: &CommandExecutionReference,
        resolution: OperationResolution,
    ) -> Option<CommandResult> {
        let sync = self.inner.domain_syncs.find(operation)?;
        match resolution {
            OperationResolution::Enforce => Some(command_error(answer::enforcement_refusal(&sync))),
            OperationResolution::Cancel => {
                // What it waits for is read first, because the sync ends as soon as it is called off.
                let waits = sync.waits();
                if !sync.cancel() {
                    return None;
                }
                Some(command_ok(answer::called_off_text(&sync, &waits)))
            }
        }
    }

    /// The lines a domain's description gives the syncs that run on it. Only the leader, which runs
    /// them, knows them.
    pub(in crate::application) async fn describe_domain_syncs(
        &self,
        domain: &DomainName,
    ) -> Vec<String> {
        if !self.runs_syncs().await {
            return vec!["running syncs: known to the leader".to_string()];
        }
        let mut lines = Vec::new();
        for sync in self.inner.domain_syncs.list() {
            if sync.domain != *domain {
                continue;
            }
            lines.push(format!("sync: {}", answer::request_text(&sync)));
            lines.push(format!(
                "sync waits for: {}",
                answer::waits_text(&sync.waits())
            ));
        }
        lines
    }

    /// The lines the cluster status gives every running sync. Only the leader, which runs them, knows
    /// them.
    pub(in crate::application) async fn cluster_status_sync_lines(&self) -> Vec<String> {
        if !self.runs_syncs().await {
            return vec!["- known to the leader".to_string()];
        }
        let mut lines = Vec::new();
        for sync in self.inner.domain_syncs.list() {
            lines.push(format!(
                "- {} sync: {}",
                sync.domain.as_str(),
                answer::request_text(&sync)
            ));
            lines.push(format!(
                "  waits for: {}",
                answer::waits_text(&sync.waits())
            ));
        }
        lines
    }

    /// Whether this server leads the cluster, and so runs its syncs.
    async fn runs_syncs(&self) -> bool {
        let leader = self.inner.consensus.current_leader().await;
        leader.as_ref() == Some(self.inner.consensus.local_node_id())
    }
}

/// Leaves the one line an ended sync has in the log. It counts partitions, and names none.
fn log_ended(id: &CommandExecutionReference, report: &SyncReport) {
    let (outcome, cause) = match report.ending {
        SyncEnding::Reached => ("reached", None),
        SyncEnding::Cancelled(cause) => ("cancelled", Some(cause.to_string())),
        SyncEnding::Failed => ("failed", None),
    };
    let counts = report.counts();
    info!(
        domain = report.domain.as_str(),
        operation = %id,
        level = %report.level,
        outcome,
        cause,
        partitions = report.partitions.len(),
        reached = counts.reached,
        cancelled = counts.cancelled,
        failed = counts.failed,
        unsaved_nodes = report.unsaved.len(),
        "a SYNC of a domain ended"
    );
}
