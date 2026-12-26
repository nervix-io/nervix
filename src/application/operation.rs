//! Operations that wait: the commands that end one by hand, and the statement that lists them.
//!
//! Layer: control plane.
//! - **Owns.** Executing `CANCEL '<id>'` and `ENFORCE '<id>'`, what each answers, the refusal of an
//!   id that does not wait, and the `SHOW OPERATIONS` observation.
//! - **Depends on.** The committed resolution of a waiting operation, the committed domain and
//!   command records, the stop owner's waits and answers, and the syncs this leader runs.
//! - **Must not know.** How an operation drains, what its teardown cuts, how a sync asks a server,
//!   or the session protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::borrow::Cow;

use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampNanosecondArray, UInt64Array};
use meticulous::ResultExt as _;
use nervix_client_wire::{StateInspectionEntity, StateInspectionResult};
use nervix_consensus::{CommandExecution, OperationResolutionOutcome};
use nervix_interconnect::domain_stop::StopWaitEntry;
use nervix_models::{
    ClusterNodeName, CommandExecutionReference, DomainName, OperationResolution,
    StateInspectionRejection, StateInspectionStage, WaitingOperation,
};
use nervix_primitives::sync::StdArc;

use super::{
    cluster_inspection::{ObservedSection, observed_answer, observed_page},
    command_result::CommandResult,
    domain_stop::{NodeStopWaits, StopWaits, answer},
    domain_sync::{LEADERSHIP_WAIT, RunningSync},
    model_mutation::{command_error, command_ok},
    session_service::SessionServiceImpl,
};

/// What one entity of one waiting operation's domain still holds in motion on one node, or what it
/// waits for there.
struct ObservedWait {
    /// The one operation that waits for it, or nothing for what every request of the domain's stop
    /// waits for.
    operation: Option<String>,
    domain: DomainName,
    /// The node it is on, or nothing while no node runs the entity.
    node: Option<String>,
    entity_kind: Option<&'static str>,
    entity: Option<String>,
    waits_for: Cow<'static, str>,
    items: Option<u64>,
}

impl ObservedWait {
    fn unanswered(domain: &DomainName, node: String) -> Self {
        Self {
            operation: None,
            domain: domain.clone(),
            node: Some(node),
            entity_kind: None,
            entity: None,
            waits_for: Cow::Borrowed("the node's answer"),
            items: None,
        }
    }

    fn of_entry(domain: &DomainName, node: String, entry: &StopWaitEntry) -> Self {
        let (entity_kind, entity) = match &entry.entity {
            Some(entity) => (
                Some(entity.kind.keyword_phrase()),
                Some(entity.identifier.as_str().to_string()),
            ),
            None => (None, None),
        };
        Self {
            operation: None,
            domain: domain.clone(),
            node: Some(node),
            entity_kind,
            entity,
            waits_for: Cow::Borrowed(entry.kind.describe()),
            items: Some(entry.items),
        }
    }
}

impl SessionServiceImpl {
    /// Executes an admitted `CANCEL '<id>'` or `ENFORCE '<id>'`. One committed entry decides it,
    /// and an execution resumed after a leader change only answers with that decision. A running
    /// sync is the exception: it is this leader's alone, so it is ended here and nothing is
    /// committed about it.
    pub(in crate::application) async fn execute_resolve_operation(
        &self,
        execution: &CommandExecution,
        operation: CommandExecutionReference,
        resolution: OperationResolution,
    ) -> CommandResult {
        let outcome = match execution.operation_resolution() {
            Some(outcome) => outcome.clone(),
            None => {
                if let Some(answer) = self.resolve_sync(&operation, resolution) {
                    return answer;
                }
                match self
                    .decide_operation(&execution.reference, &operation, resolution)
                    .await
                {
                    Ok(outcome) => outcome,
                    Err(result) => return *result,
                }
            }
        };
        match outcome {
            OperationResolutionOutcome::NotWaiting => self.refuse_not_waiting(&operation).await,
            OperationResolutionOutcome::StopCancelled { domain, remaining } => {
                self.apply_resolution(&domain).await;
                command_ok(answer::cancel_answer(&domain, &operation, &remaining))
            }
            OperationResolutionOutcome::StopEnforced {
                domain,
                start_version,
            } => {
                self.apply_resolution(&domain).await;
                self.wait_for_enforced_stop(&domain, &operation, start_version)
                    .await
            }
        }
    }

    async fn decide_operation(
        &self,
        command: &CommandExecutionReference,
        operation: &CommandExecutionReference,
        resolution: OperationResolution,
    ) -> Result<OperationResolutionOutcome, Box<CommandResult>> {
        // What the request waits for is this leader's observation, so it is kept for the cancelled
        // statement's answer before the decision that lets it answer.
        let waiting = self.inner.consensus.observer().waiting_operation(operation);
        if resolution == OperationResolution::Cancel
            && let Some(waiting) = waiting
        {
            self.inner
                .domain_stops
                .record_cancelled(operation, &waiting.domain);
        }
        if let Err(error) = self
            .inner
            .consensus
            .resolve_operation(command.clone())
            .await
        {
            let result = self
                .consensus_report_response(
                    &error,
                    format!("failed to resolve operation '{operation}'"),
                )
                .await;
            return Err(Box::new(result));
        }
        let decided = self
            .inner
            .consensus
            .current_command_execution(command)
            .await;
        let outcome = decided.and_then(|decided| decided.operation_resolution().cloned());
        outcome.ok_or_else(|| {
            Box::new(command_error(format!(
                "command execution reference '{command}' is no longer applying"
            )))
        })
    }

    /// Applies the resolved domain's state on every node, as far as they answer.
    async fn apply_resolution(&self, domain: &DomainName) {
        if let Err(error) = self.apply_current_cluster_state().await {
            tracing::warn!(
                domain = domain.as_str(),
                error = %format_args!("{error:#}"),
                "a resolved operation is not applied everywhere yet"
            );
        }
    }

    /// Why `operation` cannot be cancelled or enforced.
    async fn refuse_not_waiting(&self, operation: &CommandExecutionReference) -> CommandResult {
        let known = self
            .inner
            .consensus
            .current_command_execution(operation)
            .await;
        let why = match known {
            None => format!(
                "no command with the id '{operation}' is known, and a SYNC that ended leaves no \
                 record"
            ),
            Some(execution) if execution.is_applying() => {
                format!("command '{operation}' is under way and waits for nothing")
            }
            Some(_) => format!("command '{operation}' has finished"),
        };
        command_error(format!(
            "operation '{operation}' is not waiting: {why}; SHOW OPERATIONS lists every operation \
             that waits"
        ))
    }

    /// Every operation of the cluster that waits, and, on the leader, what each waits for.
    pub(in crate::application) async fn show_operations(&self) -> CommandResult {
        let observer = self.inner.consensus.observer();
        let revision = *observer.subscribe_applied().borrow();
        let mut operations = observer.waiting_operations();
        let mut waits = Vec::new();
        let mut previous: Option<&DomainName> = None;
        for operation in &operations {
            // Every request of one domain's stop waits for the same work.
            if previous == Some(&operation.domain) {
                continue;
            }
            previous = Some(&operation.domain);
            if let Some(found) = self.inner.domain_stops.waits(&operation.domain) {
                observe_waits(&operation.domain, &found, &mut waits);
            }
        }
        // No record shows a sync, and this leader runs every one of them.
        let leader = self.inner.consensus.local_node_id();
        for sync in self.inner.domain_syncs.list() {
            operations.push(sync.operation());
            observe_sync_waits(&sync, leader, &mut waits);
        }
        let operations = operations_batch(&operations);
        let waits = waits_batch(&waits);
        let origin = self.inner.cluster.local_node_identity().await;
        let page = observed_page(
            origin,
            revision,
            StateInspectionStage::Live,
            &[
                ObservedSection {
                    name: "operations",
                    batch: &operations,
                },
                ObservedSection {
                    name: "waits",
                    batch: &waits,
                },
            ],
        );
        let inspected = match page {
            Ok(page) => StateInspectionResult::Page(page),
            Err(error) => {
                tracing::debug!(error = %format_args!("{error:#}"), "operations inspection encoding refused");
                StateInspectionResult::Rejected(StateInspectionRejection::ReplyTooLarge.into())
            }
        };
        observed_answer(
            StateInspectionEntity::ClusterOperations,
            inspected,
            &self.inner.session_limits,
        )
    }
}

fn observe_waits(domain: &DomainName, found: &StopWaits, waits: &mut Vec<ObservedWait>) {
    for (node, node_waits) in &found.nodes {
        match node_waits {
            NodeStopWaits::Unanswered => {
                waits.push(ObservedWait::unanswered(domain, node.to_string()));
            }
            NodeStopWaits::Observed(entries) => {
                for entry in entries {
                    if entry.kind.in_motion() {
                        waits.push(ObservedWait::of_entry(domain, node.to_string(), entry));
                    }
                }
            }
        }
    }
}

/// What `sync` waits for, one entity and server at a time, with the number of the entity's partitions
/// that wait for it. Once none waits, `leader` has its leadership confirmed.
fn observe_sync_waits(sync: &RunningSync, leader: &ClusterNodeName, waits: &mut Vec<ObservedWait>) {
    let found = sync.waits();
    if found.is_empty() {
        waits.push(ObservedWait {
            operation: Some(sync.id.to_string()),
            domain: sync.domain.clone(),
            node: Some(leader.to_string()),
            entity_kind: None,
            entity: None,
            waits_for: Cow::Borrowed(LEADERSHIP_WAIT),
            items: None,
        });
        return;
    }
    for (wait, partitions) in found {
        waits.push(ObservedWait {
            operation: Some(sync.id.to_string()),
            domain: sync.domain.clone(),
            node: wait.owner.map(|owner| owner.to_string()),
            entity_kind: Some(wait.entity.kind.keyword_phrase()),
            entity: Some(wait.entity.identifier.as_str().to_string()),
            waits_for: Cow::Owned(wait.waiting_for.to_string()),
            items: Some(partitions),
        });
    }
}

/// One row per waiting request. A request Nervix made itself has no id.
fn operations_batch(operations: &[WaitingOperation]) -> RecordBatch {
    let mut ids = Vec::with_capacity(operations.len());
    let mut kinds = Vec::with_capacity(operations.len());
    let mut domains = Vec::with_capacity(operations.len());
    let mut since = Vec::with_capacity(operations.len());
    let mut clauses = Vec::with_capacity(operations.len());
    for operation in operations {
        ids.push(operation.id.as_ref().map(CommandExecutionReference::as_str));
        kinds.push(operation.kind.as_str());
        domains.push(operation.domain.as_str());
        since.push(operation.since.unix_nanos());
        clauses.push(operation.limit.map(|limit| limit.to_string()));
    }
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", StdArc::new(StringArray::from(ids))),
        ("kind", StdArc::new(StringArray::from(kinds))),
        ("domain", StdArc::new(StringArray::from(domains))),
        ("since", StdArc::new(TimestampNanosecondArray::from(since))),
        ("clause", StdArc::new(StringArray::from(clauses))),
    ];
    nullable_batch(columns, &["id", "clause"])
}

/// One row per entity and kind of work in motion, or of a copy to be made, that holds an operation
/// of the domain open.
fn waits_batch(waits: &[ObservedWait]) -> RecordBatch {
    let mut ids = Vec::with_capacity(waits.len());
    let mut domains = Vec::with_capacity(waits.len());
    let mut nodes = Vec::with_capacity(waits.len());
    let mut entity_kinds = Vec::with_capacity(waits.len());
    let mut entities = Vec::with_capacity(waits.len());
    let mut waits_for = Vec::with_capacity(waits.len());
    let mut items = Vec::with_capacity(waits.len());
    for wait in waits {
        ids.push(wait.operation.as_deref());
        domains.push(wait.domain.as_str());
        nodes.push(wait.node.as_deref());
        entity_kinds.push(wait.entity_kind);
        entities.push(wait.entity.as_deref());
        waits_for.push(wait.waits_for.as_ref());
        items.push(wait.items);
    }
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", StdArc::new(StringArray::from(ids))),
        ("domain", StdArc::new(StringArray::from(domains))),
        ("node", StdArc::new(StringArray::from(nodes))),
        ("entity_kind", StdArc::new(StringArray::from(entity_kinds))),
        ("entity", StdArc::new(StringArray::from(entities))),
        ("waits_for", StdArc::new(StringArray::from(waits_for))),
        ("items", StdArc::new(UInt64Array::from(items))),
    ];
    nullable_batch(columns, &["id", "node", "entity_kind", "entity", "items"])
}

/// A batch whose columns named in `nullable` are optional whatever this read's cells hold, so the
/// section's schema does not change with what waits.
fn nullable_batch(columns: Vec<(&str, ArrayRef)>, nullable: &[&str]) -> RecordBatch {
    let columns = columns
        .into_iter()
        .map(|(name, column)| (name, column, nullable.contains(&name)))
        .collect::<Vec<_>>();
    RecordBatch::try_from_iter_with_nullable(columns)
        .assured("every column holds one value per observed row")
}
