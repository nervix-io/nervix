//! Layer: control plane.
//! Owns: inference descriptions composed from configuration, placement and typed owner reports.
//! Depends on: validated Models, pure state identity/size decisions, runtime observation and interconnect.
//! Must not know: tensor values, publication mutation or inference execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "composes typed inference descriptions")
)]

use error_stack::Report;
use nervix_client_wire::DescribeUnitResult;
use nervix_interconnect::{
    DescribeInferencerRequest, RemoteOperationFailure, RemoteOperationSubject, RuntimeState,
};
use nervix_models::{
    ClusterNodeName, CreateInferencer, CreateSchema, DescribeInferencer, DomainName, DomainNodeRef,
    DomainNodeUnitRef, InferencerExecutionMode, InferencerStateDeclaration, InferencerStateInitial,
    InferencerStateSummary, InferencerWorkingMemory, Model, ModelKind, NodeRef, ScheduledNode,
    SchemaField, StateInspectionRejection, Unit,
};

use super::{
    CommandResult, ObservationError, SessionServiceImpl, command_error, command_ok,
    describe_stream::{PendingPart, StreamedDescribe, SummaryPart, UnitSummary, concurrent_parts},
    inspection_pages::inspection_refusal,
};
use crate::{
    application::{
        command_result::CommandRecordOutput,
        describe_output::{
            format_error_arm_lines, format_route_error_arm_lines, placement_owner,
            placement_replicas,
        },
    },
    registry::{InferencerStatePlan, inferencer_model_fingerprint},
};

/// One typed envelope owns every rendered fact; tensor declarations remain semantic Models.
struct InferencerDescription {
    definition: CreateInferencer,
    /// The schema the inferencer's state names, which gives each field its type and order.
    state_schema: Option<CreateSchema>,
    execution: InferencerExecutionMode,
    bytes_per_branch: u64,
}

/// One execution unit's placement and what its owner reported of the state the unit carries.
struct InferencerUnitDescription {
    unit: Unit,
    owner: Option<ClusterNodeName>,
    replicas: Vec<ClusterNodeName>,
    /// The owner's typed summary, or the typed refusal that takes the place of its counts when the
    /// owner cannot answer.
    state: Result<InferencerStateSummary, StateInspectionRejection>,
}

fn state_identity(node: &ScheduledNode) -> Option<RuntimeState> {
    inferencer_model_fingerprint(node).map(|model| RuntimeState::Inferencer {
        schema: node.schema_fingerprint,
        model,
    })
}

impl SessionServiceImpl {
    pub(in crate::application) async fn describe_inferencer(
        &self,
        domain: &DomainName,
        describe: DescribeInferencer,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let described = match self
            .described_model::<CreateInferencer>(domain, &describe.name)
            .await
        {
            Ok(Some(model)) => model,
            Ok(None) => {
                return command_error(format!(
                    "inferencer '{}' does not exist in domain '{}'",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
            Err(error) => {
                return command_error(format!(
                    "failed to read inferencer '{}': {error:#}",
                    describe.name.as_str()
                ));
            }
        };
        let execution = match described.config.execution_mode() {
            Ok(mode) => mode,
            Err(error) => {
                return command_error(format!("failed to describe inference execution: {error:#}"));
            }
        };
        if let Some(node) = &described.scheduled {
            let consistent = matches!(node.node.config.as_ref(), Model::Inferencer(model) if model == &described.config);
            if !consistent {
                return command_error(format!(
                    "{:#}",
                    Report::new(ObservationError::InferencerConfigurationChanged {
                        domain: domain.clone(),
                        name: describe.name.clone(),
                    })
                ));
            }
        }
        let state_schema = match &described.config.state {
            Some(state) => match self
                .described_model::<CreateSchema>(domain, state.schema.clone())
                .await
            {
                Ok(schema) => schema.map(|schema| schema.config),
                Err(error) => {
                    return command_error(format!("failed to describe inference state: {error:#}"));
                }
            },
            None => None,
        };
        let bytes_per_branch =
            InferencerStatePlan::bytes_from_validated(described.config.state.as_ref());
        let description = InferencerDescription {
            definition: described.config,
            state_schema,
            execution,
            bytes_per_branch,
        };
        let head = match description.render() {
            Ok(text) => text,
            Err(error) => {
                return command_error(format!(
                    "failed to render inferencer description: {error:#}"
                ));
            }
        };
        let mut units: Vec<PendingPart<'_>> = Vec::new();
        if let Some(node) = &described.scheduled {
            let expected = state_identity(&node.node);
            for (unit, placement) in &node.placement.units {
                let unit = *unit;
                let owner = placement.execution_node().cloned();
                let replicas = placement.replica_nodes().into_iter().cloned().collect();
                let request = DescribeInferencerRequest {
                    domain: domain.clone(),
                    name: describe.name.clone(),
                    unit,
                    state: expected,
                };
                units.push(Box::pin(async move {
                    // A unit without an owner has nobody to answer for it, as the other stateful
                    // processors report such a unit. Each owner is asked at once and waited for
                    // with no limit of its own, until it answers or liveness ends it.
                    let state = match &owner {
                        Some(owner) => self.inferencer_unit_state(owner, request).await,
                        None => Err(StateInspectionRejection::OwnerUnavailable),
                    };
                    let described = InferencerUnitDescription {
                        unit,
                        owner,
                        replicas,
                        state,
                    };
                    let lines = described.lines();
                    let result = match described.state {
                        Ok(summary) => DescribeUnitResult::Inferencer(summary),
                        Err(reason) => DescribeUnitResult::Refused(reason),
                    };
                    SummaryPart::Unit(UnitSummary {
                        unit,
                        owner: described.owner,
                        result,
                        lines,
                    })
                }));
            }
        }
        let streamed = StreamedDescribe {
            entity: DomainNodeRef::node_in(domain.clone(), ModelKind::Inferencer, &describe.name),
            head,
            unit_count: units.len(),
            parts: concurrent_parts(units, None),
        };
        match streamed.run(output).await {
            Ok(text) => command_ok(text),
            Err(failure) => command_error(format!("{failure:#}")),
        }
    }

    /// The typed summary `owner` reports for the unit `request` names, or the typed refusal that
    /// takes the place of its counts when the owner cannot answer. An owner that cannot be reached,
    /// or that answers with a failure, never fails the description of the other units; the
    /// complete failure is recorded where it is projected to the refusal.
    async fn inferencer_unit_state(
        &self,
        owner: &ClusterNodeName,
        request: DescribeInferencerRequest,
    ) -> Result<InferencerStateSummary, StateInspectionRejection> {
        if owner == self.inner.consensus.local_node_id() {
            return match self.handle_describe_inferencer_request(request).await {
                Ok(summary) => Ok(summary),
                Err(failure) => Err(owner_failure_refusal(failure)),
            };
        }
        let context = ObservationError::RemoteDescribeRequest {
            domain: request.domain.clone(),
            entity: NodeRef::new(ModelKind::Inferencer, request.name.clone()),
            node: owner.clone(),
        };
        let answer = match self.inner.interconnect.request(owner, request).await {
            Ok(answer) => answer,
            Err(error) => {
                return Err(inspection_refusal(
                    error.change_context(context),
                    StateInspectionRejection::OwnerUnavailable,
                ));
            }
        };
        match answer {
            Ok(summary) => Ok(summary),
            Err(failure) => Err(owner_failure_refusal(failure)),
        }
    }

    pub(in crate::application) async fn handle_describe_inferencer_request(
        &self,
        request: DescribeInferencerRequest,
    ) -> Result<InferencerStateSummary, RemoteOperationFailure> {
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .pause_state_count_answer_if_armed(
                DomainNodeRef::node_in(
                    request.domain.clone(),
                    ModelKind::Inferencer,
                    &request.name,
                ),
                request.unit,
            )
            .await;
        let node = self
            .prepare_owner_control_request(&request.domain, ModelKind::Inferencer, &request.name)
            .await?;
        let subject = RemoteOperationSubject::entity(
            &request.domain,
            ModelKind::Inferencer,
            request.name.clone(),
        );
        let local_node_id = self.inner.consensus.local_node_id();
        if !node.placed().unit_executes_on(request.unit, local_node_id)
            || state_identity(&node.node) != request.state
        {
            return Err(RemoteOperationFailure::Rejected { subject });
        }
        let Model::Inferencer(model) = node.node.config.as_ref() else {
            return Err(RemoteOperationFailure::Rejected { subject });
        };
        let Some(unit) = node.placement.unit(request.unit) else {
            return Err(RemoteOperationFailure::Rejected { subject });
        };
        let bytes = InferencerStatePlan::bytes_from_validated(model.state.as_ref());
        let replicas = unit.replica_nodes().into_iter().cloned().collect();
        self.inner
            .runtime
            .describe_inferencer_unit_state(
                DomainNodeUnitRef::new(
                    DomainNodeRef::node_in(request.domain, ModelKind::Inferencer, request.name),
                    request.unit,
                ),
                request.state,
                bytes,
                replicas,
            )
            .await
            .map_err(|error| RemoteOperationFailure::failed(subject, format!("{error:#}")))
    }
}

impl InferencerDescription {
    /// One state field: its type, its `INITIALIZE` value, the model input that reads it and the
    /// model output `SAVE` takes its next value from.
    fn state_field_line(
        &self,
        state: &InferencerStateDeclaration,
        field: &SchemaField,
    ) -> Result<String, Report<nervix_models::CanonicalPlexusError>> {
        let initialized = match state
            .initialize
            .iter()
            .find(|entry| entry.field == field.name)
            .map(|entry| &entry.value)
        {
            Some(InferencerStateInitial::Zeros) => "ZEROS".to_owned(),
            Some(InferencerStateInitial::Constant(expression)) => {
                nervix_models::expression_to_plexus(expression)?
            }
            None => "-".to_owned(),
        };
        let reader = self
            .definition
            .inputs
            .iter()
            .find(|input| input.state_field() == Some(&field.name));
        let read_by = match reader {
            Some(input) => nervix_models::string_literal(&input.tensor),
            None => "-".to_owned(),
        };
        let save = state.save.iter().find(|save| save.field == field.name);
        let saved_from = match save {
            Some(save) => nervix_models::string_literal(&save.output.tensor),
            None => "-".to_owned(),
        };
        Ok(format!(
            "state field {}: {}, initialized to {initialized}, read by {read_by}, saved from \
             {saved_from}",
            field.name.as_str(),
            field.ty.to_canonical_plexus(),
        ))
    }

    fn render(&self) -> Result<String, Report<nervix_models::CanonicalPlexusError>> {
        let execution = match self.execution {
            InferencerExecutionMode::PerMessage => "per message",
            InferencerExecutionMode::Batched => "batched",
        };
        let working_memory = match self.definition.working_memory {
            InferencerWorkingMemory::Released => "released",
            InferencerWorkingMemory::Retained => "retained",
        };
        let mut lines = vec![
            format!("inferencer: {}", self.definition.name.as_str()),
            format!(
                "resource: {}@{}",
                self.definition.resource.as_str(),
                self.definition.resource_version
            ),
            format!("file: {}", self.definition.file),
            format!("working memory: {working_memory}"),
            format!("execution: {execution}"),
            format!("state bytes per branch: {}", self.bytes_per_branch),
        ];
        if let Some(state) = &self.definition.state {
            lines.push(format!("state schema: {}", state.schema.as_str()));
            for field in self.state_schema.iter().flat_map(|schema| &schema.fields) {
                lines.push(self.state_field_line(state, field)?);
            }
        }
        lines.push("definition:".to_owned());
        lines.extend(
            self.definition
                .to_canonical_plexus()?
                .lines()
                .map(|line| format!("  {line}")),
        );
        lines.extend(format_error_arm_lines("", &self.definition.error_arms)?);
        lines.extend(format_route_error_arm_lines(
            &self.definition.output_routes,
        )?);
        Ok(lines.join("\n"))
    }
}

impl InferencerUnitDescription {
    /// The lines `DESCRIBE INFERENCER` reports for this unit. A partition prefixes each line with
    /// its label, as the other stateful processors' `DESCRIBE` labels a unit. A missing owner and a
    /// missing replica list read as `-`, as every placement line writes them. A unit whose owner
    /// cannot answer reports its typed refusal in place of each count and of each scheduled
    /// replica's progress.
    fn lines(&self) -> Vec<String> {
        let label = self.unit.label_suffix();
        let prefix = if label.is_empty() {
            String::new()
        } else {
            format!("{} ", label.trim_start())
        };
        let owner = placement_owner(self.owner.as_ref());
        let replicas = placement_replicas(&self.replicas, ", ");
        let mut lines = vec![
            format!("{prefix}owner: {owner}"),
            format!("{prefix}replicas: {replicas}"),
        ];
        match &self.state {
            Ok(state) => {
                lines.push(format!("{prefix}branches: {}", state.branches));
                lines.push(format!("{prefix}state bytes: {}", state.state_bytes));
                lines.push(format!(
                    "{prefix}private state bytes: {}",
                    state.state_bytes
                ));
                lines.push(format!("{prefix}sessions: {}", state.sessions));
                lines.push(format!("{prefix}session bytes: {}", state.session_bytes));
                lines.push(format!("{prefix}model bytes: {}", state.model_bytes));
                lines.push(format!("{prefix}run bytes: {}", state.run_bytes));
                lines.push(format!(
                    "{prefix}published revision: {}",
                    revision(state.published_revision)
                ));
                lines.push(format!(
                    "{prefix}persisted revision: {}",
                    revision(state.persisted_revision)
                ));
                for replica in &state.replicas {
                    lines.push(format!(
                        "{prefix}replica {} replicated revision: {}",
                        replica.node.as_str(),
                        revision(replica.replicated_revision)
                    ));
                }
            }
            Err(reason) => {
                let refused = format!("unavailable ({})", reason.as_ref());
                for count in [
                    "branches",
                    "state bytes",
                    "private state bytes",
                    "sessions",
                    "session bytes",
                    "model bytes",
                    "run bytes",
                    "published revision",
                    "persisted revision",
                ] {
                    lines.push(format!("{prefix}{count}: {refused}"));
                }
                for replica in &self.replicas {
                    lines.push(format!(
                        "{prefix}replica {} replicated revision: {refused}",
                        replica.as_str()
                    ));
                }
            }
        }
        lines
    }
}

fn revision(value: Option<u64>) -> String {
    match value {
        Some(value) => value.to_string(),
        None => "unavailable".to_owned(),
    }
}

/// The typed refusal that takes the place of a unit's counts when its owner answered with a
/// failure. An owner that is not ready yet says so; an owner that does not serve the unit, holds no
/// such entity or could not read its summary leaves the owner unavailable. The diagnostic records
/// the complete failure before its projection leaves this boundary.
fn owner_failure_refusal(failure: RemoteOperationFailure) -> StateInspectionRejection {
    let reason = match &failure {
        RemoteOperationFailure::NotReady { .. } => StateInspectionRejection::NotReady,
        RemoteOperationFailure::Rejected { .. }
        | RemoteOperationFailure::Unavailable { .. }
        | RemoteOperationFailure::Failed { .. } => StateInspectionRejection::OwnerUnavailable,
    };
    inspection_refusal(
        Report::new(ObservationError::RemoteDescribeFailure { failure }),
        reason,
    )
}

#[cfg(test)]
#[path = "inferencer_tests.rs"]
mod tests;
