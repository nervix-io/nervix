//! Restoring configuration, users and resources from a backup archive.
//!
//! Layer: control plane.
//!
//! - **Owns.** Serving one restore stream: waiting for its staging room, staging and verifying its
//!   archive, planning the restore before anything changes, admitting it as a persistent command
//!   under its execution reference, applying its steps in their fixed order with each step recorded
//!   in consensus, and the report the restore answers with. A dry run stops after planning and
//!   records nothing.
//! - **Depends on.** The archive format's reader, the language layer to parse each domain's
//!   models, the decision layer's restore and transaction planners, consensus for admission and
//!   step progress, resource imports, the direct model batch, and the staging area.
//! - **Must not know.** Which transport carried the stream, or how a client reads or stores its
//!   archive.
//!
//! Nothing is written before the whole archive has verified and the whole restore has planned. A
//! restore is then a persistent command whose effect records every step it applies, so a new
//! leader, or a retry that sends the archive again, resumes it from the first step not recorded
//! and never applies a recorded step twice. Only the node a client streamed the archive to holds
//! it; a leader without it waits for the client to send it again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

mod archives;
mod branch_state;
mod conversions;
mod inferencer;
mod installation;
mod materialized;
#[cfg(all(test, feature = "testing"))]
mod memory_tests;
pub(super) mod partitions;
mod planned_memory;
mod prepare;
mod runner;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
mod staging_room;
#[cfg(all(test, feature = "testing"))]
mod staging_tests;
mod steps;

use std::collections::{BTreeMap, BTreeSet};

use arch_into::ArchInto as _;
use error_stack::Report;
use futures_util::Stream;
use meticulous::OptionExt as _;
use nervix_backup::DescribedRuntimeState;
use nervix_consensus::{CommandExecution, RestoreExecution, UserAuthentication};
use nervix_models::{
    ClusterSchedule, CommandExecutionReference, DomainName, DomainStatus, DomainStopCause,
    LicensingStopReason, ModelKind, NodeRef, PlacedNode, Restore, RestoreArchive, RestoreLifecycle,
    RestoreMode, RestoreReport, RestoreScope, RestoreState, RestoreStep, RestoreStepOutcome,
    RestoreStepReport, RestoredDomain, RestoredUsers, SchemaFingerprint, Timestamp, Unit,
    UserAccountId, UserName,
};
use nervix_primitives::sync::Arc;
use tracing::{error, info};

pub(in crate::application) use self::{
    archives::{RestoreArchives, RestoreStreamPart, StagingRefusal},
    prepare::VerifiedArchive,
};
use self::{
    archives::{RetainedArchive, StagingOutcome, stage_restore_archive},
    planned_memory::RestoredMemory,
    prepare::{PlannedRestore, RestoreRefusal},
    runner::{RestoreRunEnd, applied_steps, run_restore_steps},
    staging_room::{RestoreRoom, StagedRestoreArchive},
    steps::{ServerRestoreSteps, StepResumption},
};
use super::{
    backup::retained::RetainedArtifact,
    command_execution::{CommandAdmission, CommandExecutionOwnerGuard, PersistentCommandRequest},
    command_result::{
        CommandDiagnostic, CommandDisposition, CommandOrigin, CommandResponse, CommandResult,
        OutcomeUnknownCause,
    },
    domain_clock::current_timestamp,
    maintenance::StepFailure,
    memory_report::MemoryWarningText,
    model_mutation::{command_error, command_ok},
    session_service::SessionServiceImpl,
    subscription::SessionSubscriptions,
};
use crate::registry::{RestorePlan, WindowStateSkip, deduplicator_skip_reason};

/// The archives this node's restores read, as the server stages them.
pub(in crate::application) type ServerRestoreArchives =
    RestoreArchives<StagedRestoreArchive, VerifiedArchive>;

/// A restore whose every step is applied, with the archive and the plan they were applied from.
struct AppliedRestore {
    archive: VerifiedArchive,
    plan: RestorePlan,
    steps: Vec<RestoreStepReport>,
}

/// The restore a stream's start asks for.
pub(in crate::application) struct RestoreRequest {
    pub(in crate::application) reference: CommandExecutionReference,
    pub(in crate::application) restore: Restore,
    pub(in crate::application) archive: RestoreArchive,
}

/// What the archive of a restore stream is for, as the restore is recorded now.
enum ArchiveUse {
    /// The restore is new, or it applies without an archive on this node, and goes on from this one.
    Needed,
    /// This node holds the archive, so the restore is applying here, under a caller that waits for
    /// it or under reconciliation.
    HeldHere,
    /// The restore ended, and its outcome is recorded.
    Ended,
}

/// How a restore stream is answered.
pub(in crate::application) enum RestoreAnswer {
    /// The outcome of the restore, as the persistent command it is.
    Outcome(Box<CommandResponse>),
    /// The stream did not carry the archive its start declared, and no restore ran.
    Refused(StagingRefusal),
}

impl RestoreAnswer {
    fn outcome(response: CommandResponse) -> Self {
        Self::Outcome(Box::new(response))
    }
}

impl SessionServiceImpl {
    /// Serves the restore `request` names from the archive `parts` carry. A transport failure while
    /// the stream is read is returned as the transport's own error.
    pub(in crate::application) async fn serve_restore_stream<P, E>(
        &self,
        authentication: &UserAuthentication,
        request: RestoreRequest,
        parts: P,
        revoked: fn() -> E,
    ) -> Result<RestoreAnswer, E>
    where
        P: Stream<Item = Result<RestoreStreamPart, E>> + Unpin + Send,
    {
        let leader = self.inner.consensus.current_leader().await;
        if leader.as_ref() != Some(self.inner.consensus.local_node_id()) {
            return Ok(self.restore_led_elsewhere().await);
        }
        match request.restore.mode {
            RestoreMode::DryRun => {
                self.dry_run_restore(authentication.account_id(), request, parts)
                    .await
            }
            RestoreMode::Apply => {
                self.apply_restore_stream(authentication, request, parts, revoked)
                    .await
            }
        }
    }

    /// The answer to a restore this node does not lead the cluster for, which names the leader.
    async fn restore_led_elsewhere(&self) -> RestoreAnswer {
        let leader = self.inner.consensus.current_leader().await;
        let redirect = self.not_leader_response("", leader.into()).await;
        RestoreAnswer::outcome(CommandResponse::executed(redirect))
    }

    /// Stages and verifies the archive, plans the restore, and answers with the plan. Nothing is
    /// recorded, and the archive is released when the answer is built.
    async fn dry_run_restore<P, E>(
        &self,
        owner: UserAccountId,
        request: RestoreRequest,
        parts: P,
    ) -> Result<RestoreAnswer, E>
    where
        P: Stream<Item = Result<RestoreStreamPart, E>> + Unpin + Send,
    {
        let room = match self.claim_restore_room(&request).await {
            RestoreRoom::Held(room) => room,
            RestoreRoom::Answered(answer) => return Ok(answer),
        };
        let staged = match stage_restore_archive(room, request.archive, parts).await {
            StagingOutcome::Staged(archive) => archive,
            StagingOutcome::Refused(refusal) => return Ok(RestoreAnswer::Refused(refusal)),
            StagingOutcome::Transport(error) => return Err(error),
        };
        let result = match self.plan_dry_run(owner, &request, staged).await {
            Ok(report) => {
                let message = dry_run_message(&request.restore, &report);
                CommandResult {
                    diagnostics: memory_diagnostics(&report),
                    restore: Some(Box::new(report)),
                    ..command_ok(message)
                }
            }
            Err(refusal) => restore_refused(&refusal),
        };
        Ok(RestoreAnswer::outcome(CommandResponse::executed(result)))
    }

    /// Plans a dry run: the archive verified, the restore, and the transaction planner's report on
    /// each domain's model run.
    async fn plan_dry_run(
        &self,
        owner: UserAccountId,
        request: &RestoreRequest,
        staged: StagedRestoreArchive,
    ) -> Result<RestoreReport, Report<RestoreRefusal>> {
        let verified = self.verify_restore_archive(Arc::new(staged)).await?;
        let PlannedRestore {
            archive,
            plan,
            model_runs,
        } = self
            .plan_new_restore(owner, &request.restore, verified)
            .await?;
        let mut domains = Vec::with_capacity(plan.domains.len());
        for (domain, planned_models) in plan.domains.values().zip(model_runs) {
            domains.push(RestoredDomain {
                source: domain.source.clone(),
                domain: domain.target.clone(),
                resource_versions: count(domain.versions.len()),
                models: count(domain.models.len()),
                status: domain.activation.status.clone(),
                start_version: domain.activation.start_version,
                planned_models,
                applied_memory_warnings: None,
            });
        }
        let steps = plan
            .steps()
            .into_iter()
            .map(|step| RestoreStepReport {
                step,
                outcome: RestoreStepOutcome::Planned,
            })
            .collect();
        let users = plan.users.as_ref().map(|users| users.outcome);
        Ok(RestoreReport {
            mode: RestoreMode::DryRun,
            archive: request.archive,
            captured_at: archive.captured_at(),
            users,
            domains,
            steps,
        })
    }

    /// Serves a restore that applies: waits for the archive's staging room and stages the archive,
    /// unless this node already holds it or the restore already ended, and then verifies it, plans a
    /// new restore before admitting it, and runs the command in a task of its own, so all of it goes
    /// on once the archive arrived, whether or not the caller waits.
    async fn apply_restore_stream<P, E>(
        &self,
        authentication: &UserAuthentication,
        request: RestoreRequest,
        parts: P,
        revoked: fn() -> E,
    ) -> Result<RestoreAnswer, E>
    where
        P: Stream<Item = Result<RestoreStreamPart, E>> + Unpin + Send,
    {
        let mut held = None;
        let staged = loop {
            nervix_primitives::task::consume_budget().await;
            match self.archive_use(&request.reference).await {
                // The stream is answered at once rather than held open while the restore applies; a
                // later repetition returns its outcome.
                ArchiveUse::HeldHere => {
                    let response = self
                        .restore_still_applying(authentication.account_id(), &request)
                        .await;
                    return Ok(RestoreAnswer::outcome(response));
                }
                ArchiveUse::Ended => break None,
                ArchiveUse::Needed => {}
            }
            let Some(room) = held.take() else {
                match self.claim_restore_room(&request).await {
                    // An earlier call for the same restore can have gone on while this one waited, so
                    // what the archive is for is asked again before any of it is read.
                    RestoreRoom::Held(room) => held = Some(room),
                    RestoreRoom::Answered(answer) => return Ok(answer),
                }
                continue;
            };
            match stage_restore_archive(room, request.archive, parts).await {
                StagingOutcome::Staged(archive) => break Some(archive),
                StagingOutcome::Refused(refusal) => return Ok(RestoreAnswer::Refused(refusal)),
                StagingOutcome::Transport(error) => return Err(error),
            }
        };
        // The whole archive arrived, so the restore no longer depends on the caller: it is
        // verified, planned and applied in a task of its own, which goes on when the caller
        // disconnects.
        let service = self.clone();
        let owner = authentication.account_id();
        let user = authentication.user().clone();
        let command = authentication
            .while_current(|| {
                self.inner.service_tasks.spawn(async move {
                    service
                        .admit_and_run_restore(owner, user, request, staged)
                        .await
                })
            })
            .ok_or_else(revoked)?;
        let response = match command.await {
            Ok(Some(response)) => response,
            Ok(None) => CommandResponse::executed(command_error(
                "the node shut down before the restore finished; send it again with the same \
                 execution reference to learn its outcome"
                    .to_string(),
            )),
            Err(error) => CommandResponse::executed(command_error(format!(
                "the restore task failed: {error}"
            ))),
        };
        Ok(RestoreAnswer::outcome(response))
    }

    /// What an archive streamed for the restore `reference` names is for now.
    async fn archive_use(&self, reference: &CommandExecutionReference) -> ArchiveUse {
        let execution = self
            .inner
            .consensus
            .current_command_execution(reference)
            .await;
        match execution {
            None => ArchiveUse::Needed,
            Some(execution) if !execution.is_applying() => ArchiveUse::Ended,
            Some(_) if self.inner.restore_archives.retains(reference) => ArchiveUse::HeldHere,
            Some(_) => ArchiveUse::Needed,
        }
    }

    /// Verifies the archive a stream staged, plans a restore not admitted yet, and runs the
    /// restore command. Every refusal happens before the restore writes anything.
    ///
    /// One call for a restore at a time does this here. A repetition therefore finds what the call
    /// before it recorded, rather than plan the restore against what that one already changed, and it
    /// waits for its turn before it holds any memory the call before it may need to end.
    async fn admit_and_run_restore(
        &self,
        owner: UserAccountId,
        user: UserName,
        request: RestoreRequest,
        staged: Option<StagedRestoreArchive>,
    ) -> CommandResponse {
        let _owner = self
            .inner
            .command_executions
            .lock(request.reference.clone())
            .await;
        let mut targets = BTreeSet::new();
        let mut verified = None;
        let existing = self
            .inner
            .consensus
            .current_command_execution(&request.reference)
            .await;
        let applies = match &existing {
            None => true,
            Some(execution) => execution.is_applying(),
        };
        if applies && let Some(staged) = staged {
            let mut archive = match self.verify_restore_archive(Arc::new(staged)).await {
                Ok(archive) => archive,
                Err(refusal) => return CommandResponse::executed(restore_refused(&refusal)),
            };
            if existing.is_none() {
                let planned = match self
                    .plan_new_restore(owner, &request.restore, archive)
                    .await
                {
                    Ok(planned) => planned,
                    Err(refusal) => return CommandResponse::executed(restore_refused(&refusal)),
                };
                targets = planned.plan.target_domains();
                archive = planned.archive;
            }
            verified = Some(archive);
        }
        self.run_restore_command(owner, user, request, targets, verified)
            .await
    }

    /// The answer to a repetition of a restore still applying on this node: its identity is
    /// checked against the admitted restore, and its outcome is not known yet.
    async fn restore_still_applying(
        &self,
        owner: UserAccountId,
        request: &RestoreRequest,
    ) -> CommandResponse {
        let persistent = match PersistentCommandRequest::restore(
            request.restore.clone(),
            request.archive,
            BTreeSet::new(),
        ) {
            Ok(persistent) => persistent,
            Err(error) => return CommandResponse::executed(command_error(format!("{error:#}"))),
        };
        match self
            .admit_persistent_command(request.reference.clone(), owner, &persistent, None)
            .await
        {
            Ok(CommandAdmission::Admitted(_) | CommandAdmission::Existing(_)) => {
                let message = format!(
                    "restore '{}' is still applying; send it again with the same execution \
                     reference to learn its outcome",
                    request.reference
                );
                CommandResponse {
                    result: CommandResult {
                        diagnostics: vec![CommandDiagnostic::unlocated(message.clone())],
                        ..CommandResult::new(
                            CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::StillApplying),
                            message,
                        )
                    },
                    origin: CommandOrigin::Recovered,
                }
            }
            Err(result) => CommandResponse::executed(*result),
        }
    }

    /// Plans a restore not yet admitted, including each domain's model run, so every refusal
    /// happens before the restore writes anything.
    async fn plan_new_restore(
        &self,
        owner: UserAccountId,
        restore: &Restore,
        verified: VerifiedArchive,
    ) -> Result<PlannedRestore, Report<RestoreRefusal>> {
        self.refuse_resume_under_licensing_stop(restore)?;
        self.plan_whole_restore(owner, restore, verified).await
    }

    /// A restore that would run its domains is refused before admission while the licensing stop
    /// gate is closed. A restore already admitted is not: if the gate closes while it applies, its
    /// last step leaves the domains stopped with the licensing cause.
    fn refuse_resume_under_licensing_stop(
        &self,
        restore: &Restore,
    ) -> Result<(), Report<RestoreRefusal>> {
        if restore.lifecycle == RestoreLifecycle::Resume
            && let Some(reason) = self.committed_licensing_stop()
        {
            return Err(Report::new(RestoreRefusal::LicensingStop { reason }));
        }
        Ok(())
    }

    /// Admits the restore, or joins its earlier admission, retains the archive this stream staged
    /// for it, and runs it to its outcome. The caller owns the restore's execution reference.
    async fn run_restore_command(
        &self,
        owner: UserAccountId,
        user: UserName,
        request: RestoreRequest,
        targets: BTreeSet<DomainName>,
        verified: Option<VerifiedArchive>,
    ) -> CommandResponse {
        let persistent = match PersistentCommandRequest::restore(
            request.restore.clone(),
            request.archive,
            targets,
        ) {
            Ok(persistent) => persistent,
            Err(error) => return CommandResponse::executed(command_error(format!("{error:#}"))),
        };
        let admission = self
            .admit_persistent_command(request.reference.clone(), owner, &persistent, None)
            .await;
        let (execution, origin) = match admission {
            Ok(CommandAdmission::Admitted(execution)) => (execution, CommandOrigin::Executed),
            Ok(CommandAdmission::Existing(execution)) => (execution, CommandOrigin::Recovered),
            Err(result) => return CommandResponse::executed(*result),
        };
        if execution.is_applying()
            && let Some(verified) = verified
        {
            let Some(retained_until) = self.restore_retained_until(&request.reference) else {
                return CommandResponse::executed(command_error(format!(
                    "execution reference '{}' names no time its retry validity starts from",
                    request.reference
                )));
            };
            let archive = RetainedArchive {
                file: verified.staged(),
                contents: Some(verified),
            };
            let retained = self.inner.restore_archives.retain(
                request.reference.clone(),
                owner,
                request.archive,
                retained_until,
                archive,
            );
            if let Err(refusal) = retained {
                return CommandResponse::executed(command_error(refusal.to_string()));
            }
        }
        let mut subscriptions = SessionSubscriptions::for_user(owner, user);
        let result = self
            .complete_persistent_command_request(execution, &mut subscriptions)
            .await;
        CommandResponse { result, origin }
    }

    /// The instant a restore's archive stops being retained: when the retry validity of its
    /// execution reference ends, after which no retry can resume it.
    pub(in crate::application) fn restore_retained_until(
        &self,
        reference: &CommandExecutionReference,
    ) -> Option<Timestamp> {
        let issued_at = reference.retry_issued_at().ok()?;
        issued_at
            .checked_add(self.command_execution_policy().retry_validity())
            .ok()
    }

    /// Whether no retry can send the archive of the restore `reference` names any more.
    pub(in crate::application) fn restore_archive_retry_ended(
        &self,
        reference: &CommandExecutionReference,
    ) -> bool {
        match self.restore_retained_until(reference) {
            Some(retained_until) => current_timestamp() >= retained_until,
            None => true,
        }
    }

    /// Ends an applying restore whose archive no retry can send any more where it stopped: the
    /// steps it recorded stay applied, and its outcome names the first step it did not reach.
    pub(in crate::application) async fn finish_restore_without_archive(
        &self,
        execution: CommandExecution,
        owner_guard: CommandExecutionOwnerGuard,
    ) -> Option<StepFailure> {
        let _owner_guard = owner_guard;
        let recorded = match execution.restore_execution() {
            Some(restore) => restore.completed_steps().len(),
            None => 0,
        };
        let message = format!(
            "restore stopped after the steps it recorded: its archive was not sent to this leader \
             again before the retry validity of execution reference '{}' ended; the {recorded} \
             steps it applied stay applied",
            execution.reference
        );
        let result = CommandResult {
            diagnostics: vec![CommandDiagnostic::unlocated(message.clone())],
            ..command_error(message)
        };
        let owner = execution
            .owner()
            .verified("the reconciliation index contains only applying executions");
        let digest = execution
            .request_digest()
            .verified("the reconciliation index contains only applying executions");
        match self
            .record_command_outcome(execution.reference.clone(), owner, digest, &result)
            .await
        {
            Ok(_) => None,
            Err(unfinished) => {
                if unfinished.failure.is_fatal() {
                    error!(
                        reference = %execution.reference,
                        error = %unfinished.result.message,
                        "failed to record the end of a restore whose archive no retry can send"
                    );
                }
                self.broadcast_error(format!(
                    "failed to record the end of restore '{}': {}",
                    execution.reference, unfinished.result.message
                ));
                Some(unfinished.failure)
            }
        }
    }

    /// Applies every step of the admitted restore `execution` records that is not recorded yet, in
    /// order, from the archive this node retains for it.
    ///
    /// A step that finds no room for a keyspace it converts ends the run of the steps. The restore
    /// then releases its archive description and plan, admits them together with the room the
    /// step needs, and continues from that keyspace. It waits for Data with its previous charge
    /// released.
    pub(in crate::application) async fn execute_restore(
        &self,
        execution: &CommandExecution,
        restore: RestoreExecution,
    ) -> CommandResult {
        let owner = execution
            .owner()
            .verified("an applying execution retains its owner");
        let Some(retained) =
            self.inner
                .restore_archives
                .take(&execution.reference, owner, &restore.archive)
        else {
            return restore_failed_before_steps(format!(
                "this leader no longer holds the archive of execution reference '{}'",
                execution.reference
            ));
        };
        let RetainedArchive { file, contents } = retained;
        let mut archive = match contents {
            Some(contents) => contents,
            // An earlier run of the restore ended with what the archive's verification read.
            None => match self.verify_restore_archive(file.clone()).await {
                Ok(contents) => contents,
                Err(refusal) => return restore_failed_before_steps(format!("{refusal:#}")),
            },
        };
        // What the servers have left before this run changes anything.
        let live = self.member_runs().await.voter_identities();
        let mut memory = RestoredMemory::new(self.server_rooms(&live).await);
        let mut recorded = restore.completed_steps().clone();
        let mut resumption = StepResumption::default();
        let applied = loop {
            nervix_primitives::task::consume_budget().await;
            let plan = match self
                .plan_restore(&restore.restore, &archive, &recorded, Some(owner))
                .await
            {
                Ok(plan) => plan,
                Err(refusal) => return restore_failed_before_steps(format!("{refusal:#}")),
            };
            let mut effects = ServerRestoreSteps {
                service: self,
                execution,
                plan: &plan,
                archive: &archive,
                state: restore.restore.state,
                resumption,
                memory: &mut memory,
            };
            let run = run_restore_steps(&plan.steps(), &recorded, &mut effects).await;
            let steps = run.steps;
            resumption = effects.resumption;
            match run.end {
                RestoreRunEnd::Completed => {
                    break AppliedRestore {
                        archive,
                        plan,
                        steps,
                    };
                }
                RestoreRunEnd::LeadershipLost(redirect) => {
                    drop(plan);
                    archive.release_conversion_room(self.inner.runtime.executor());
                    self.inner
                        .restore_archives
                        .put_back(&execution.reference, &file, archive);
                    return *redirect;
                }
                RestoreRunEnd::MissingRoom { room: needed } => {
                    recorded = applied_steps(&steps);
                    drop(plan);
                    let reopened = match self.reopen_with_conversion_room(archive, needed).await {
                        Ok(reopened) => reopened,
                        Err(refusal) => {
                            return restore_failed_before_steps(format!("{refusal:#}"));
                        }
                    };
                    archive = reopened.archive;
                    resumption.room = Some(reopened.conversions);
                }
                RestoreRunEnd::Failed { step, reason } => {
                    self.count_restored_memory(&plan, None, &mut memory).await;
                    let restored = self.restored_users(&execution.reference).await;
                    let mut report =
                        restore_report(&restore, &plan, &archive, restored, steps, &memory);
                    let stopped = self.restored_domains_stopped_by_licensing(&report).await;
                    settle_licensing_stops(&mut report, &stopped);
                    return restore_failed_at(&step, &reason, report);
                }
                RestoreRunEnd::Rejected {
                    step,
                    disposition,
                    reason,
                } => {
                    self.count_restored_memory(&plan, None, &mut memory).await;
                    let restored = self.restored_users(&execution.reference).await;
                    let mut report =
                        restore_report(&restore, &plan, &archive, restored, steps, &memory);
                    let stopped = self.restored_domains_stopped_by_licensing(&report).await;
                    settle_licensing_stops(&mut report, &stopped);
                    return CommandResult {
                        disposition,
                        ..restore_failed_at(&step, &reason, report)
                    };
                }
            }
        };
        let AppliedRestore {
            archive,
            plan,
            steps,
        } = applied;
        self.count_restored_memory(&plan, None, &mut memory).await;
        let restored = self.restored_users(&execution.reference).await;
        let mut report = restore_report(&restore, &plan, &archive, restored, steps, &memory);
        let stopped = self.restored_domains_stopped_by_licensing(&report).await;
        settle_licensing_stops(&mut report, &stopped);
        let schedule = self.inner.consensus.current_schedule().await;
        let mut warnings =
            restore_state_warnings(&plan, &archive, &schedule, restore.restore.state);
        warnings.extend(memory_diagnostics(&report));
        let message = restore_message(&restore.restore, &report, &stopped);
        info!(
            execution_reference = %execution.reference,
            domains = report.domains.len(),
            "restored backup archive"
        );
        CommandResult {
            restore: Some(Box::new(report)),
            diagnostics: warnings,
            ..command_ok(message)
        }
    }

    /// The restored domains a licensing stop left stopped, with its reason, read from their
    /// committed records. A `RESUME` whose licensing stop gate closed while it applied leaves its
    /// domains stopped with the licensing cause instead of running (specification §10.7).
    async fn restored_domains_stopped_by_licensing(
        &self,
        report: &RestoreReport,
    ) -> BTreeMap<DomainName, LicensingStopReason> {
        let mut stopped = BTreeMap::new();
        for restored in &report.domains {
            nervix_primitives::task::consume_budget().await;
            let Some(committed) = self.inner.consensus.current_domain(&restored.domain).await
            else {
                continue;
            };
            if committed.status == DomainStatus::Stopped
                && let Some(DomainStopCause::Licensing(reason)) = committed.stop_cause()
            {
                stopped.insert(restored.domain.clone(), reason);
            }
        }
        stopped
    }

    /// What the users step of the restore `reference` names did, as consensus recorded it.
    async fn restored_users(&self, reference: &CommandExecutionReference) -> Option<RestoredUsers> {
        let execution = self
            .inner
            .consensus
            .current_command_execution(reference)
            .await?;
        execution.restore_execution()?.restored_users()
    }

    /// Releases every restore archive whose retry validity ended by `now`, and every archive whose
    /// restore no longer applies, wherever it ended: no attempt reads it again. A restore still
    /// reading an archive keeps its file until the read ends. Returns the instant the earliest
    /// remaining archive's retry validity ends.
    pub(in crate::application) async fn release_restore_archives(
        &self,
        now: Timestamp,
    ) -> Option<Timestamp> {
        let archives = &self.inner.restore_archives;
        for reference in archives.references() {
            nervix_primitives::task::consume_budget().await;
            let execution = self
                .inner
                .consensus
                .current_command_execution(&reference)
                .await;
            if restore_archive_ended(execution.as_ref()) {
                archives.release(&reference);
            }
        }
        let next = archives.sweep(now);
        self.inner
            .runtime
            .metrics()
            .record_restore_archive_bytes(archives.retained_bytes(RetainedArtifact::length));
        next
    }
}

/// Whether no attempt can read the archive of the restore whose committed execution is
/// `execution` any more: the restore finished, expired or was reclaimed from the records.
fn restore_archive_ended(execution: Option<&CommandExecution>) -> bool {
    match execution {
        Some(execution) => !execution.is_applying(),
        None => true,
    }
}

/// A count of planned items, as the report carries it.
fn count(items: usize) -> u64 {
    items.arch_into()
}

/// The report of a restore that applied `outcomes`, with what the servers lack for the domains
/// `memory` counts.
fn restore_report(
    restore: &RestoreExecution,
    plan: &RestorePlan,
    archive: &VerifiedArchive,
    users: Option<RestoredUsers>,
    outcomes: Vec<RestoreStepReport>,
    memory: &RestoredMemory,
) -> RestoreReport {
    let domains = plan
        .domains
        .values()
        .map(|domain| RestoredDomain {
            source: domain.source.clone(),
            domain: domain.target.clone(),
            resource_versions: count(domain.versions.len()),
            models: count(domain.models.len()),
            status: domain.activation.status.clone(),
            start_version: domain.activation.start_version,
            planned_models: None,
            applied_memory_warnings: memory.warnings_of(&domain.target),
        })
        .collect();
    RestoreReport {
        mode: RestoreMode::Apply,
        archive: restore.archive,
        captured_at: archive.captured_at(),
        users,
        domains,
        steps: outcomes,
    }
}

/// Skips are a successful restore outcome, but the operator must see which state was not
/// installed. Derive the diagnostics from the verified archive and published schedule so a
/// resumed command reports the same warnings even when its state step was already recorded.
fn restore_state_warnings(
    plan: &RestorePlan,
    archive: &VerifiedArchive,
    schedule: &ClusterSchedule,
    state: RestoreState,
) -> Vec<CommandDiagnostic> {
    if state == RestoreState::ConfigurationOnly {
        return Vec::new();
    }
    let mut warnings = Vec::new();
    for domain in plan.domains.values() {
        let mut lifecycles = Vec::new();
        for archived in archive.states_for(&domain.source) {
            if let DescribedRuntimeState::BranchLifecycle { lifecycle, .. } = archived {
                lifecycles.push(lifecycle);
            }
        }
        for skipped in archive.skipped_state_for(&domain.source) {
            if state == RestoreState::WithoutSourceOffsets
                && skipped.path.as_str().contains("/state/kafka_offset/")
            {
                continue;
            }
            warnings.push(CommandDiagnostic::unlocated(format!(
                "warning: skipped state section '{}' while restoring domain '{}': {}",
                skipped.path, domain.target, skipped.reason,
            )));
        }
        for archived in archive.states_for(&domain.source) {
            let (kind, entity, unit, schema) = match archived {
                DescribedRuntimeState::Wasm { descriptor, .. } => (
                    ModelKind::WasmProcessor,
                    &descriptor.entity,
                    descriptor.unit,
                    Some(descriptor.schema),
                ),
                DescribedRuntimeState::KafkaOffsets { offsets, .. } => {
                    if state == RestoreState::WithoutSourceOffsets {
                        continue;
                    }
                    (
                        ModelKind::Ingestor,
                        &offsets.entity,
                        offsets.unit,
                        Some(offsets.schema),
                    )
                }
                DescribedRuntimeState::Materialized { descriptor, .. } => (
                    ModelKind::Relay,
                    &descriptor.entity,
                    descriptor.unit,
                    Some(descriptor.schema),
                ),
                DescribedRuntimeState::BranchLifecycle { lifecycle, .. } => (
                    lifecycle.owner_kind,
                    &lifecycle.entity,
                    lifecycle.unit,
                    Some(lifecycle.schema),
                ),
                DescribedRuntimeState::Deduplicator { descriptor, .. } => (
                    ModelKind::Deduplicator,
                    &descriptor.entity,
                    descriptor.unit,
                    Some(descriptor.schema),
                ),
                DescribedRuntimeState::Inferencer { descriptor, .. } => (
                    ModelKind::Inferencer,
                    &descriptor.entity,
                    descriptor.unit,
                    Some(descriptor.schema),
                ),
                DescribedRuntimeState::Window { descriptor, .. } => (
                    ModelKind::WindowProcessor,
                    &descriptor.entity,
                    descriptor.unit,
                    Some(descriptor.schema),
                ),
            };
            let reference = NodeRef::new(kind, entity.clone());
            let node = schedule
                .domain(&domain.target)
                .and_then(|scheduled| scheduled.node(&reference));
            let published_schema = restored_state_schema(node, unit);
            let mut reason = state_skip_reason(schema, published_schema);
            if let DescribedRuntimeState::Deduplicator { descriptor, .. } = archived
                && reason.is_none()
            {
                reason = deduplicator_skip_reason(descriptor, lifecycles.iter().copied());
            }
            if let DescribedRuntimeState::Window { descriptor, .. } = archived
                && let Some(window) = domain.branch_state_schemas.window(&descriptor.entity)
                && let Some(skip) = window.skip_of(descriptor, lifecycles.iter().copied())
            {
                // A window's schema fingerprint covers its model, so a changed model also fails
                // the generic schema check; the model is the more precise reason to report.
                let model_changed = skip == WindowStateSkip::ModelChanged;
                if model_changed || reason.is_none() {
                    reason = Some(skip.reason());
                }
            }
            if let Some(reason) = reason {
                warnings.push(CommandDiagnostic::unlocated(format!(
                    "warning: skipped {} state '{}' in domain '{}': {reason}",
                    kind.as_str(),
                    entity,
                    domain.target,
                )));
            }
        }
    }
    warnings
}

/// What the servers lack of the memory planned for each domain of a restore or of its dry run.
fn memory_diagnostics(report: &RestoreReport) -> Vec<CommandDiagnostic> {
    let mut diagnostics = Vec::new();
    for restored in &report.domains {
        let Some(warnings) = restored.memory_warnings() else {
            continue;
        };
        let text = MemoryWarningText {
            warnings: &warnings,
            domain: Some(&restored.domain),
        };
        for message in text.messages() {
            diagnostics.push(CommandDiagnostic::unlocated(message));
        }
    }
    diagnostics
}

/// The schema fingerprint under which the restored schedule installs state archived for `node` in
/// `unit`: none when it installs no state archived there.
fn restored_state_schema(node: Option<PlacedNode<'_>>, unit: Unit) -> Option<SchemaFingerprint> {
    let PlacedNode { node, placement } = node?;
    // A parametrizer's partitions place an archived key's state in the unit the restored count
    // gives the key, whichever unit archived it, so such state is restored even from a unit the
    // restored schedule no longer holds.
    if placement.unit(unit).is_some() || node.partition_parametrizer().is_some() {
        return Some(node.schema_fingerprint);
    }
    None
}

fn state_skip_reason(
    archived: Option<SchemaFingerprint>,
    published: Option<SchemaFingerprint>,
) -> Option<&'static str> {
    match published {
        None => Some("the entity is absent from the restored schedule"),
        Some(published) if archived.is_some_and(|archived| archived != published) => {
            Some("the archived schema fingerprint does not match the restored schedule")
        }
        Some(_) => None,
    }
}

/// A restore refused before it wrote anything.
fn restore_refused(refusal: &Report<RestoreRefusal>) -> CommandResult {
    let message = format!("restore refused: {refusal:#}");
    let disposition = match refusal.downcast_ref::<crate::registry::RestorePlanError>() {
        Some(crate::registry::RestorePlanError::UserAccessSelfTarget { user }) => {
            CommandDisposition::UserAccessSelfTarget(user.clone())
        }
        Some(crate::registry::RestorePlanError::LastEnabledUser) => {
            CommandDisposition::LastEnabledUser
        }
        _ => CommandDisposition::Failed,
    };
    CommandResult {
        diagnostics: vec![CommandDiagnostic::unlocated(message.clone())],
        ..CommandResult::new(disposition, message)
    }
}

/// An admitted restore that cannot reach its first step not yet recorded.
fn restore_failed_before_steps(reason: String) -> CommandResult {
    let message = format!("restore failed: {reason}; the steps it recorded stay applied");
    CommandResult {
        diagnostics: vec![CommandDiagnostic::unlocated(message.clone())],
        ..command_error(message)
    }
}

/// A restore that failed at `step`, with the report of what it applied before it.
fn restore_failed_at(step: &RestoreStep, reason: &str, report: RestoreReport) -> CommandResult {
    let message =
        format!("restore failed at step '{step}': {reason}; the steps before it stay applied");
    CommandResult {
        diagnostics: vec![CommandDiagnostic::unlocated(message.clone())],
        restore: Some(Box::new(report)),
        ..CommandResult::new(CommandDisposition::Failed, message)
    }
}

/// What a restore's scope names, for its messages.
fn scope_label(restore: &Restore) -> String {
    match &restore.scope {
        RestoreScope::Cluster { .. } => "the cluster".to_string(),
        RestoreScope::Domain {
            domain,
            target: Some(target),
        } => format!("domain '{domain}' as '{target}'"),
        RestoreScope::Domain {
            domain,
            target: None,
        } => format!("domain '{domain}'"),
    }
}

/// The counts a report sums over its domains, and its users, as a message lists them.
fn report_counts(report: &RestoreReport) -> String {
    let mut versions = 0_u64;
    let mut models = 0_u64;
    for domain in &report.domains {
        versions = versions.checked_add(domain.resource_versions).assured(
            "the versions of every domain are counted from lists this node holds in memory",
        );
        models = models
            .checked_add(domain.models)
            .assured("the models of every domain are counted from lists this node holds in memory");
    }
    let users = match &report.users {
        Some(users) => format!(
            ", users {} created, {} skipped, {} replaced",
            users.created, users.skipped, users.replaced
        ),
        None => String::new(),
    };
    format!(
        "{} domains, {versions} resource versions, {models} models{users}",
        report.domains.len()
    )
}

/// Reports each restored domain a licensing stop left stopped as stopped: that is the lifecycle it
/// reached after complete publication, not the running one the restore planned.
fn settle_licensing_stops(
    report: &mut RestoreReport,
    stopped: &BTreeMap<DomainName, LicensingStopReason>,
) {
    for restored in &mut report.domains {
        if stopped.contains_key(&restored.domain) {
            restored.status = DomainStatus::Stopped;
        }
    }
}

fn restore_message(
    restore: &Restore,
    report: &RestoreReport,
    stopped: &BTreeMap<DomainName, LicensingStopReason>,
) -> String {
    let lifecycle = match restore.lifecycle {
        RestoreLifecycle::Stopped => "stopped".to_owned(),
        RestoreLifecycle::Resume => resumed_lifecycle(report, stopped),
    };
    format!(
        "restored {} from '{}': {}; restored domains are {lifecycle}",
        scope_label(restore),
        restore.source,
        report_counts(report)
    )
}

/// What a `RESUME` left its restored domains as: running at their archived lifecycle, except those
/// a licensing stop gate that closed while it applied left stopped (specification §10.7).
fn resumed_lifecycle(
    report: &RestoreReport,
    stopped: &BTreeMap<DomainName, LicensingStopReason>,
) -> String {
    let Some(reason) = stopped.values().next() else {
        return "running at their archived lifecycle".to_owned();
    };
    if stopped.len() == report.domains.len() {
        return format!("stopped by licensing: {reason}");
    }
    let names: Vec<String> = stopped.keys().map(|domain| format!("'{domain}'")).collect();
    format!(
        "running at their archived lifecycle, except {}, stopped by licensing: {reason}",
        names.join(", ")
    )
}

fn dry_run_message(restore: &Restore, report: &RestoreReport) -> String {
    format!(
        "dry run: restoring {} from '{}' would create {}; nothing was changed",
        scope_label(restore),
        restore.source,
        report_counts(report)
    )
}

#[cfg(test)]
mod backup_state_warning_tests {
    use super::*;

    #[test]
    fn a_restore_reports_only_state_the_schedule_will_skip() {
        let archived = SchemaFingerprint::from_digest([1; 32]);
        let published = SchemaFingerprint::from_digest([2; 32]);
        assert_eq!(
            state_skip_reason(Some(archived), None),
            Some("the entity is absent from the restored schedule")
        );
        assert_eq!(
            state_skip_reason(Some(archived), Some(published)),
            Some("the archived schema fingerprint does not match the restored schedule")
        );
        assert_eq!(state_skip_reason(Some(archived), Some(archived)), None);
        assert_eq!(state_skip_reason(None, Some(published)), None);
    }

    fn relay(partitions: Option<u16>) -> nervix_models::NodeSchedule {
        use std::num::{NonZeroU16, NonZeroUsize};

        use meticulous::{OptionExt as _, ResultExt as _};
        use nervix_models::{
            CreateRelay, CreateSchema, Model, NodeSchedule, ParametrizerName, RelayName,
            RelayParametrization, ResolvedParametrization, SchemaName,
        };

        let parametrizer =
            ParametrizerName::parse("by_tenant").assured("the test parametrizer name is valid");
        let relay = CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: RelayName::parse("events").assured("the test relay name is valid"),
            schema: SchemaName::parse("event").assured("the test schema name is valid"),
            buffer: NonZeroUsize::MIN,
            parametrization: RelayParametrization::parametrized_by(parametrizer.clone()),
            materialized_state: None,
        };
        let node = NodeSchedule::new(Model::Relay(relay), SchemaFingerprint::from_digest([3; 32]));
        let Some(count) = partitions else {
            return node;
        };
        let key_schema = CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse("tenant_key").assured("the test schema name is valid"),
            fields: Vec::new(),
        };
        let count = nervix_models::ResolvedParametrizerPartitions::Direct(
            NonZeroU16::new(count).assured("the test partition count is positive"),
        );
        node.with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
            parametrizer,
            key_schema,
            count,
        )))
    }

    #[test]
    fn state_a_parametrizer_s_partitions_divide_is_restored_from_any_archived_unit() {
        let partitioned = relay(Some(4));
        // The restored schedule places no unit 6 of four partitions: the archived state of a key a
        // shrink had not moved yet still lies there, and the restore places it in the key's unit.
        assert!(partitioned.placement.unit(Unit::partition(6)).is_none());
        assert_eq!(
            restored_state_schema(Some(partitioned.placed()), Unit::partition(6)),
            Some(partitioned.node.schema_fingerprint)
        );
    }

    #[test]
    fn state_of_a_unit_the_restored_schedule_lacks_is_skipped_when_no_partitions_divide_it() {
        let undivided = relay(None);
        assert!(undivided.placement.unit(Unit::partition(6)).is_none());
        assert_eq!(
            restored_state_schema(Some(undivided.placed()), Unit::partition(6)),
            None
        );
        assert_eq!(restored_state_schema(None, Unit::SINGLE), None);
    }
}

#[cfg(test)]
mod licensing_stop_report_tests {
    //! The report and message of a `RESUME` the licensing stop gate closed under.

    use std::num::NonZeroU64;

    use meticulous::ResultExt as _;
    use nervix_models::ArchiveDigest;

    use super::*;

    fn domain(name: &str) -> DomainName {
        DomainName::parse(name).assured("the test domain is an identifier-shaped literal")
    }

    fn restored(name: &str, status: DomainStatus) -> RestoredDomain {
        RestoredDomain {
            source: domain(name),
            domain: domain(name),
            resource_versions: 0,
            models: 0,
            status,
            start_version: 4,
            planned_models: None,
            applied_memory_warnings: None,
        }
    }

    fn resume() -> Restore {
        Restore {
            scope: RestoreScope::Cluster {
                existing_users: nervix_models::ExistingUserPolicy::Fail,
            },
            source: "cluster.nvxb".to_owned(),
            mode: RestoreMode::Apply,
            state: RestoreState::All,
            lifecycle: RestoreLifecycle::Resume,
        }
    }

    /// The report of a completed `RESUME` of two domains, as planned: both running.
    fn resumed_report() -> RestoreReport {
        RestoreReport {
            mode: RestoreMode::Apply,
            archive: RestoreArchive {
                total_bytes: NonZeroU64::MIN,
                digest: ArchiveDigest::from_bytes([7; 32]),
            },
            captured_at: Timestamp::from_unix_nanos(1),
            users: None,
            domains: vec![
                restored("first", DomainStatus::Running),
                restored("second", DomainStatus::Running),
            ],
            steps: Vec::new(),
        }
    }

    #[test]
    fn a_resume_reports_the_domains_a_licensing_stop_left_stopped() {
        let reason = LicensingStopReason::EphemeralExpired {
            expired_at: Timestamp::from_unix_nanos(1_000),
        };

        let mut report = resumed_report();
        let none = BTreeMap::new();
        settle_licensing_stops(&mut report, &none);
        assert_eq!(
            report,
            resumed_report(),
            "without a licensing stop the plan stands"
        );
        assert!(
            restore_message(&resume(), &report, &none)
                .ends_with("; restored domains are running at their archived lifecycle")
        );

        let all = BTreeMap::from([(domain("first"), reason), (domain("second"), reason)]);
        settle_licensing_stops(&mut report, &all);
        assert_eq!(
            report.domains,
            vec![
                restored("first", DomainStatus::Stopped),
                restored("second", DomainStatus::Stopped),
            ]
        );
        let message = restore_message(&resume(), &report, &all);
        assert!(
            message.ends_with(&format!(
                "; restored domains are stopped by licensing: {reason}"
            )),
            "{message}"
        );

        // A domain whose installation committed before the gate closed runs until the leader's
        // licensing stop reaches it.
        let mut report = resumed_report();
        let second = BTreeMap::from([(domain("second"), reason)]);
        settle_licensing_stops(&mut report, &second);
        assert_eq!(
            report.domains,
            vec![
                restored("first", DomainStatus::Running),
                restored("second", DomainStatus::Stopped),
            ]
        );
        let message = restore_message(&resume(), &report, &second);
        assert!(
            message.ends_with(&format!(
                "; restored domains are running at their archived lifecycle, except 'second', \
                 stopped by licensing: {reason}"
            )),
            "{message}"
        );
    }
}

#[cfg(test)]
mod archive_release_tests {
    //! The decision that releases a restore archive once its restore no longer applies.

    use meticulous::ResultExt as _;
    use nervix_consensus::CommandExecutionEffect;

    use super::*;

    fn applying_restore() -> CommandExecution {
        let reference = CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000001")
            .assured("the fixture reference is a UUIDv7");
        CommandExecution::applying(
            reference,
            UserAccountId::FIRST,
            None,
            [1; 32],
            Timestamp::from_unix_nanos(1),
            CommandExecutionEffect::Transaction {
                transaction_id: "restore-attempt".to_string(),
                source: "STOP".to_string(),
                statement: Box::new(nervix_models::Statement::StopDomain(
                    nervix_models::StopDomain::default(),
                )),
            },
        )
    }

    #[test]
    fn an_archive_is_kept_while_its_restore_applies() {
        assert!(!restore_archive_ended(Some(&applying_restore())));
    }

    #[test]
    fn an_archive_whose_execution_left_the_records_is_released() {
        assert!(restore_archive_ended(None));
    }
}
