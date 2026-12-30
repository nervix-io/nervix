//! Atomic publication and durable command progress for cluster parameters.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Comparing captured policy and model inputs, and publishing one parameter revision.
//! - **Depends on.** Typed vocabulary values and the replicated command and schedule records.
//! - **Must not know.** Model validation, sessions, parsing or runtime installation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns replicated parameter publication")
)]

use super::*;

/// The complete policy and model snapshot a parameter transition was validated against. Where the
/// models' units run decides no parameter, so no placement is part of it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ClusterParameterPlanningInputs {
    pub current: ClusterParameterRecord,
    pub schedule: BTreeMap<DomainName, DomainSchedule>,
    pub domains: BTreeMap<DomainName, DomainState>,
    pub resources: Vec<nervix_models::ResourceVersion>,
    pub capabilities: BTreeMap<ClusterNodeName, NodeCapabilityRecord>,
}

fn inputs(state: &StateMachineData) -> Option<ClusterParameterPlanningInputs> {
    state
        .parameters
        .map(|current| ClusterParameterPlanningInputs {
            current,
            schedule: state
                .schedule
                .schedules()
                .map(|(domain, schedule)| (domain.clone(), schedule.clone()))
                .collect(),
            domains: (&state.domains).into(),
            resources: state.resources.versions.values().cloned().collect(),
            capabilities: state
                .last_membership
                .membership()
                .nodes()
                .filter_map(|(node, _)| {
                    let record = &state.node_records.get(node)?.record.claim;
                    let admitted = state
                        .node_admission_fences
                        .get(node)
                        .is_none_or(|fence| record.identity.incarnation() > *fence);
                    admitted.then(|| (node.clone(), record.clone()))
                })
                .collect(),
        })
}

pub(super) fn seed(
    state: &mut StateMachineData,
    values: ClusterParameterValues,
) -> AppliedConsensusCommand {
    if state.parameters.is_some() {
        return AppliedConsensusCommand::applied(StateMachineChanges::default());
    }
    state.raise_password_work(
        nervix_models::PasswordCost::try_from(values.password_iterations())
            .assured("the cluster parameter already validates the password cost"),
    );
    state.parameters = Some(ClusterParameterRecord {
        revision: std::num::NonZeroU64::MIN,
        values,
    });
    AppliedConsensusCommand::applied(StateMachineChanges {
        schedule_changed: true,
        ..Default::default()
    })
}

pub(super) fn apply(
    state: &mut StateMachineData,
    reference: &nervix_models::CommandExecutionReference,
    expected: &ClusterParameterPlanningInputs,
) -> AppliedConsensusCommand {
    let Some(mut execution) = state.command_executions.get(reference).cloned() else {
        return AppliedConsensusCommand::conflict(
            ConsensusConflict::ClusterParameterExecutionMissing,
        );
    };
    let CommandExecutionState::Applying { effect, .. } = &mut execution.state else {
        return AppliedConsensusCommand::conflict(
            ConsensusConflict::ClusterParameterExecutionMissing,
        );
    };
    let CommandExecutionEffect::AlterCluster { changes, applied } = effect.as_mut() else {
        return AppliedConsensusCommand::conflict(
            ConsensusConflict::ClusterParameterExecutionMissing,
        );
    };
    // Progress and the publication are one replicated write. Recovery never reapplies an earlier
    // change over a newer command's values.
    if applied.is_some() {
        return AppliedConsensusCommand::applied(StateMachineChanges::default());
    }
    if inputs(state).as_ref() != Some(expected) {
        return AppliedConsensusCommand::conflict(ConsensusConflict::ClusterParameterInputsChanged);
    }
    let values = match expected.current.values.changed(changes) {
        Ok(values) => values,
        Err(error) => {
            return AppliedConsensusCommand::conflict(ConsensusConflict::InvalidClusterParameter {
                issue: error.current_context().clone(),
            });
        }
    };
    if let Err(error) = values.validate_runtime_capabilities(expected.capabilities.values()) {
        return AppliedConsensusCommand::conflict(ConsensusConflict::InvalidClusterParameter {
            issue: error.current_context().clone(),
        });
    }
    let label_limits = nervix_models::EntityLabelLimits::from(&values);
    if label_limits != nervix_models::EntityLabelLimits::from(&expected.current.values) {
        // These records are checked in the same state-machine write that publishes the policy,
        // so a concurrent label edit and a limit reduction cannot both admit a forbidden set.
        for labels in state.entity_label_sets() {
            if let Err(error) = labels.validate(&label_limits) {
                return AppliedConsensusCommand::conflict(ConsensusConflict::EntityLabels {
                    issue: Box::new(crate::EntityLabelWriteError::InvalidLabels {
                        issue: error.current_context().clone(),
                    }),
                });
            }
        }
    }
    let record = ClusterParameterRecord {
        revision: expected
            .current
            .revision
            .checked_add(1)
            .assured("a cluster cannot apply 2^64 parameter changes"),
        values,
    };
    *applied = Some(Box::new(record));
    state.command_executions.replace(execution);
    state.raise_password_work(
        nervix_models::PasswordCost::try_from(record.values.password_iterations())
            .assured("the candidate already validates the password cost"),
    );
    state.parameters = Some(record);
    AppliedConsensusCommand::applied(StateMachineChanges {
        schedule_changed: true,
        ..Default::default()
    })
}

impl Observer {
    pub fn cluster_parameters(&self) -> Option<ClusterParameterRecord> {
        self.inner.store.inner.state().parameters
    }

    pub fn cluster_parameter_planning_inputs(&self) -> Option<ClusterParameterPlanningInputs> {
        inputs(&self.inner.store.inner.state())
    }
}

impl Proposer {
    pub async fn seed_cluster_parameters(
        &self,
        values: ClusterParameterValues,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::SeedClusterParameters {
                values: Box::new(values),
            })
            .await?;
        Self::applied_response(response.data)
    }

    pub async fn alter_cluster_parameters(
        &self,
        reference: nervix_models::CommandExecutionReference,
        inputs: ClusterParameterPlanningInputs,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::AlterClusterParameters {
                reference,
                inputs: Box::new(inputs),
            })
            .await?;
        Self::applied_response(response.data)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{
        ClusterParameterChange, ClusterParameterUpdates, CommandExecutionReference, Timestamp,
    };

    use super::*;

    fn capability_record() -> nervix_models::NodeCapabilityRecord {
        let mut record =
            nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
                .node_capability_record();
        record.capabilities.data_memory.data = std::num::NonZeroU64::new(
            ClusterParameterValues::default().endpoint_websocket_receive_bytes(),
        )
        .assured("the fixture supports the default cluster receive limits");
        record
    }

    fn seeded() -> StateMachineData {
        let mut state = StateMachineData::default();
        assert_eq!(
            seed(&mut state, ClusterParameterValues::default()).response,
            ConsensusResponse::Applied
        );
        state
    }

    fn committed_capability(
        claim: nervix_models::NodeCapabilityRecord,
    ) -> nervix_models::CommittedNodeRecord {
        let mut arbitrary =
            nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary);
        let mut record = arbitrary.node_record();
        record.claim = claim;
        nervix_models::CommittedNodeRecord {
            revision: 1,
            record,
        }
    }

    #[test]
    fn deadline_validation_captures_only_admitted_capability_incarnations() {
        let mut state = seeded();
        let current = ClusterNodeName::parse("current").assured("fixture node");
        let departed = ClusterNodeName::parse("departed").assured("fixture node");
        let incarnation = ClusterNodeIncarnation::new(7);
        let mut record = capability_record();
        record.identity = nervix_models::ClusterNodeIdentity::new(current.clone(), incarnation);
        record.capabilities.shutdown = nervix_models::ShutdownSettings::default().capabilities();
        record.capabilities.database_volume_bytes = u64::MAX;
        state
            .node_records
            .insert(current.clone(), committed_capability(record.clone()));
        record.identity = nervix_models::ClusterNodeIdentity::new(departed.clone(), incarnation);
        record.capabilities.shutdown.shutdown_timeout = Duration::from_secs(1);
        record.capabilities.database_volume_bytes = 1;
        state
            .node_records
            .insert(departed.clone(), committed_capability(record));
        let nodes = BTreeMap::from([(current.clone(), BasicNode::new("localhost:9000"))]);
        let membership = openraft::Membership::new(vec![nodes.keys().cloned().collect()], nodes)
            .assured("one admitted member");
        state.last_membership = Arc::new(StoredMembership::new(None, membership));

        let captured = inputs(&state).assured("the cluster is seeded");
        assert_eq!(captured.capabilities.len(), 1);
        assert!(captured.capabilities.contains_key(&current));
        captured
            .current
            .values
            .validate_runtime_capabilities(captured.capabilities.values())
            .assured("the departed node's retained claim cannot refuse a live policy");
        state.node_admission_fences.insert(current, incarnation);
        assert!(
            inputs(&state)
                .assured("the cluster is seeded")
                .capabilities
                .is_empty()
        );
        assert_eq!(state.node_records.len(), 2, "history remains retained");
    }

    #[test]
    fn runtime_capabilities_name_the_first_admitted_node_whose_volume_is_too_small() {
        const GIB: u64 = 1 << 30;
        let claim = |node: &str, database_volume_bytes: u64| {
            let mut record = capability_record();
            record.identity = nervix_models::ClusterNodeIdentity::new(
                ClusterNodeName::parse(node).assured("fixture node"),
                ClusterNodeIncarnation::new(1),
            );
            record.capabilities.shutdown =
                nervix_models::ShutdownSettings::default().capabilities();
            record.capabilities.database_volume_bytes = database_volume_bytes;
            record
        };
        let values = ClusterParameterValues::default();
        let roomy = claim("node-1", 64 * GIB);
        let small = claim("node-2", 8 * GIB);
        let tiny = claim("node-3", GIB);

        values
            .validate_runtime_capabilities([&roomy])
            .assured("a volume above both quotas admits the policy");
        let refused = values
            .validate_runtime_capabilities([&roomy, &small, &tiny])
            .err()
            .assured("a node whose volume cannot hold the extracted quota refuses the policy");
        let nervix_models::ClusterParameterError::NodeVolume {
            parameter, node, ..
        } = refused.current_context()
        else {
            panic!("a quota beyond a volume refuses as one: {refused:?}");
        };
        assert_eq!(
            *parameter,
            nervix_models::ClusterParameterKey::ResourceMaxExtractedBytes
        );
        assert_eq!(node.as_str(), "node-2");

        let mut short_budget = roomy.clone();
        short_budget.capabilities.shutdown.shutdown_timeout = Duration::from_secs(1);
        short_budget.capabilities.database_volume_bytes = GIB;
        assert!(
            matches!(
                values
                    .validate_runtime_capabilities([&short_budget])
                    .err()
                    .assured("both checks refuse this claim")
                    .current_context(),
                nervix_models::ClusterParameterError::NodeDeadline { .. }
            ),
            "the lifecycle budget is still judged first for each claim"
        );
    }

    fn admit(state: &mut StateMachineData, name: &str, seconds: u64) -> CommandExecutionReference {
        admit_changes(
            state,
            name,
            vec![ClusterParameterChange::NodeUnavailabilityTimeout(
                Duration::from_secs(seconds),
            )],
        )
    }

    fn admit_changes(
        state: &mut StateMachineData,
        name: &str,
        changes: Vec<ClusterParameterChange>,
    ) -> CommandExecutionReference {
        let reference =
            CommandExecutionReference::parse(name).assured("the test execution reference is valid");
        let changes =
            ClusterParameterUpdates::try_from(changes).assured("the command assigns each key once");
        let execution = CommandExecution::applying(
            reference.clone(),
            UserName::parse("operator").assured("the fixture user is valid"),
            None,
            [3; 32],
            Timestamp::from_unix_nanos(1),
            CommandExecutionEffect::AlterCluster {
                changes,
                applied: None,
            },
        );
        let policy = CommandExecutionAdmissionPolicy::at(
            Timestamp::from_unix_nanos(1),
            Duration::from_secs(60),
            16,
        );
        state.command_executions.insert_admitted(execution, &policy);
        reference
    }

    #[test]
    fn recovery_of_a_published_command_keeps_a_later_commands_values() {
        let mut state = seeded();
        let first = admit(&mut state, "first.1", 15);
        let captured = inputs(&state).assured("the cluster is seeded");
        assert_eq!(
            apply(&mut state, &first, &captured).response,
            ConsensusResponse::Applied
        );
        let first_publication = state.parameters.assured("the publication exists");
        let second = admit(&mut state, "second.1", 20);
        let latest = inputs(&state).assured("the cluster is seeded");
        assert_eq!(
            apply(&mut state, &second, &latest).response,
            ConsensusResponse::Applied
        );
        assert_eq!(
            apply(&mut state, &first, &captured).response,
            ConsensusResponse::Applied
        );
        let current = state.parameters.assured("the publication exists");
        assert_eq!(
            current.values.node_unavailability_timeout(),
            Duration::from_secs(20)
        );
        assert!(current.revision > first_publication.revision);
        assert!(
            matches!(state.command_executions.get(&first).and_then(CommandExecution::effect), Some(CommandExecutionEffect::AlterCluster { applied: Some(record), .. }) if **record == first_publication)
        );
    }

    #[test]
    fn a_changed_model_snapshot_refuses_the_entire_parameter_publication() {
        let mut state = seeded();
        let reference = admit(&mut state, "change.1", 15);
        let captured = inputs(&state).assured("the cluster is seeded");
        let before = state.parameters;
        let domain = DomainName::parse("orders").assured("the fixture domain is valid");
        let scheduled = nervix_models::ScheduledDomain::new(domain.clone(), [], Vec::new());
        state.schedule_domain(&domain, Some(&scheduled));
        assert_eq!(
            apply(&mut state, &reference, &captured).response,
            ConsensusResponse::Conflict(ConsensusConflict::ClusterParameterInputsChanged)
        );
        assert_eq!(state.parameters, before);
        assert!(matches!(
            state
                .command_executions
                .get(&reference)
                .and_then(CommandExecution::effect),
            Some(CommandExecutionEffect::AlterCluster { applied: None, .. })
        ));
    }

    #[test]
    fn a_quota_beyond_an_admitted_node_volume_refuses_the_entire_parameter_publication() {
        let mut state = seeded();
        let node = ClusterNodeName::parse("small").assured("fixture node");
        let mut record = capability_record();
        record.identity =
            nervix_models::ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(3));
        record.capabilities.shutdown = nervix_models::ShutdownSettings::default().capabilities();
        let volume: u64 = 32 << 30;
        record.capabilities.database_volume_bytes = volume;
        state
            .node_records
            .insert(node.clone(), committed_capability(record));
        let nodes = BTreeMap::from([(node.clone(), BasicNode::new("localhost:9000"))]);
        let membership = openraft::Membership::new(vec![nodes.keys().cloned().collect()], nodes)
            .assured("one admitted member");
        state.last_membership = Arc::new(StoredMembership::new(None, membership));

        let beyond = admit_changes(
            &mut state,
            "quota.1",
            vec![ClusterParameterChange::ResourceMaxExtractedBytes(
                volume + 1,
            )],
        );
        let captured = inputs(&state).assured("the cluster is seeded");
        let before = state.parameters;
        assert_eq!(
            apply(&mut state, &beyond, &captured).response,
            ConsensusResponse::Conflict(ConsensusConflict::InvalidClusterParameter {
                issue: nervix_models::ClusterParameterError::NodeVolume {
                    parameter: nervix_models::ClusterParameterKey::ResourceMaxExtractedBytes,
                    node,
                    requested: volume + 1,
                    available: volume,
                },
            })
        );
        assert_eq!(
            state.parameters, before,
            "a refused change publishes nothing"
        );
        assert!(matches!(
            state
                .command_executions
                .get(&beyond)
                .and_then(CommandExecution::effect),
            Some(CommandExecutionEffect::AlterCluster { applied: None, .. })
        ));

        let fitting = admit_changes(
            &mut state,
            "quota.2",
            vec![ClusterParameterChange::ResourceMaxExtractedBytes(volume)],
        );
        let captured = inputs(&state).assured("the cluster is seeded");
        assert_eq!(
            apply(&mut state, &fitting, &captured).response,
            ConsensusResponse::Applied
        );
        assert_eq!(
            state
                .parameters
                .assured("the publication exists")
                .values
                .resource_max_extracted_bytes(),
            volume
        );
    }

    /// Operational capabilities that start a health round every `interval`.
    fn probing_every(
        interval: Duration,
    ) -> nervix_primitives::sync::StdArc<nervix_models::NodeOperationalCapabilities> {
        let control_plane = nervix_models::ControlPlaneCapabilities::resolve(
            nervix_models::ControlPlaneCapabilityValues {
                health_probe_interval: Some(interval),
                ..Default::default()
            },
        )
        .assured("the fixture interval is positive and within the setting's bound");
        nervix_primitives::sync::StdArc::new(nervix_models::NodeOperationalCapabilities {
            control_plane,
            ..Default::default()
        })
    }

    #[test]
    fn websocket_limits_that_exceed_an_admitted_nodes_data_leave_the_policy_intact() {
        let mut state = seeded();
        let node = ClusterNodeName::parse("websocket-worker").assured("fixture node");
        let mut record = capability_record();
        record.identity =
            nervix_models::ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(3));
        record.capabilities.database_volume_bytes = u64::MAX;
        let available = record.capabilities.data_memory.data.get();
        state
            .node_records
            .insert(node.clone(), committed_capability(record));
        let nodes = BTreeMap::from([(node.clone(), BasicNode::new("localhost:9000"))]);
        let membership = openraft::Membership::new(vec![nodes.keys().cloned().collect()], nodes)
            .assured("one admitted member");
        state.last_membership = Arc::new(StoredMembership::new(None, membership));

        let current = state.parameters.assured("the cluster is seeded");
        let above = admit_changes(
            &mut state,
            "ws.1",
            vec![ClusterParameterChange::EndpointWebsocketMaxMessageBytes(
                current.values.endpoint_websocket_max_message_bytes() + 1,
            )],
        );
        let captured = inputs(&state).assured("the cluster is seeded");
        assert_eq!(
            apply(&mut state, &above, &captured).response,
            ConsensusResponse::Conflict(ConsensusConflict::InvalidClusterParameter {
                issue: nervix_models::ClusterParameterError::EndpointWebsocketReceiveCapacity {
                    node,
                    required: available + 2,
                    available,
                },
            })
        );
        assert_eq!(state.parameters, Some(current));
    }

    #[test]
    fn a_timeout_an_admitted_node_cannot_probe_within_refuses_the_entire_parameter_publication() {
        let mut state = seeded();
        let node = ClusterNodeName::parse("slow-probes").assured("fixture node");
        let mut record = capability_record();
        record.identity =
            nervix_models::ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(3));
        record.capabilities.shutdown = nervix_models::ShutdownSettings::default().capabilities();
        record.capabilities.database_volume_bytes = u64::MAX;
        let interval = Duration::from_secs(2);
        record.operational = probing_every(interval);
        state
            .node_records
            .insert(node.clone(), committed_capability(record));
        let nodes = BTreeMap::from([(node.clone(), BasicNode::new("localhost:9000"))]);
        let membership = openraft::Membership::new(vec![nodes.keys().cloned().collect()], nodes)
            .assured("one admitted member");
        state.last_membership = Arc::new(StoredMembership::new(None, membership));

        // Two seconds hold the two-second round but not its 200ms probe.
        let beyond = admit(&mut state, "timeout.1", 2);
        let captured = inputs(&state).assured("the cluster is seeded");
        let before = state.parameters;
        assert_eq!(
            apply(&mut state, &beyond, &captured).response,
            ConsensusResponse::Conflict(ConsensusConflict::InvalidClusterParameter {
                issue: nervix_models::ClusterParameterError::NodeHealthProbeInterval {
                    node,
                    timeout: Duration::from_secs(2),
                    health_probe_interval: interval,
                    probe_timeout: Duration::from_millis(200),
                },
            })
        );
        assert_eq!(
            state.parameters, before,
            "a refused change publishes nothing"
        );
        assert!(matches!(
            state
                .command_executions
                .get(&beyond)
                .and_then(CommandExecution::effect),
            Some(CommandExecutionEffect::AlterCluster { applied: None, .. })
        ));

        let fitting = admit(&mut state, "timeout.2", 3);
        let captured = inputs(&state).assured("the cluster is seeded");
        assert_eq!(
            apply(&mut state, &fitting, &captured).response,
            ConsensusResponse::Applied
        );
        assert_eq!(
            state
                .parameters
                .assured("the publication exists")
                .values
                .node_unavailability_timeout(),
            Duration::from_secs(3)
        );
    }

    #[test]
    fn runtime_capabilities_name_the_first_admitted_node_whose_health_probes_cannot_fit() {
        let claim = |node: &str, interval: Duration| {
            let mut record = capability_record();
            record.identity = nervix_models::ClusterNodeIdentity::new(
                ClusterNodeName::parse(node).assured("fixture node"),
                ClusterNodeIncarnation::new(1),
            );
            record.capabilities.shutdown =
                nervix_models::ShutdownSettings::default().capabilities();
            record.capabilities.database_volume_bytes = u64::MAX;
            record.operational = probing_every(interval);
            record
        };
        let values = ClusterParameterValues::default();
        let prompt = claim("node-1", Duration::from_secs(1));
        let slow = claim("node-2", Duration::from_secs(9));
        let slower = claim("node-3", Duration::from_secs(30));

        values
            .validate_runtime_capabilities([&prompt])
            .assured("one-second rounds fit the default timeout");
        let refused = values
            .validate_runtime_capabilities([&prompt, &slow, &slower])
            .err()
            .assured("a node whose rounds fill the timeout refuses the policy");
        let nervix_models::ClusterParameterError::NodeHealthProbeInterval {
            node,
            health_probe_interval,
            ..
        } = refused.current_context()
        else {
            panic!("a round longer than the timeout refuses as one: {refused:?}");
        };
        assert_eq!(node.as_str(), "node-2");
        assert_eq!(*health_probe_interval, Duration::from_secs(9));
    }

    #[test]
    fn a_parameter_publication_invalidates_captured_model_inputs() {
        let mut state = seeded();
        let domain = DomainName::parse("orders").assured("the fixture domain is valid");
        let model_inputs = state.domain_planning_inputs(&domain);
        let reference = admit(&mut state, "change.1", 15);
        let captured = inputs(&state).assured("the cluster is seeded");
        assert_eq!(
            apply(&mut state, &reference, &captured).response,
            ConsensusResponse::Applied
        );
        assert_ne!(state.domain_planning_inputs(&domain), model_inputs);
    }

    #[test]
    fn seeding_is_one_publication_and_never_replaces_committed_values() {
        let mut state = seeded();
        let before = state.parameters;
        let values = ClusterParameterValues::resolve(nervix_models::ClusterParameterSeedValues {
            node_unavailability_timeout: Some(Duration::from_secs(27)),
            ..Default::default()
        })
        .assured("the proposed seed is valid");
        assert_eq!(
            seed(&mut state, values).response,
            ConsensusResponse::Applied
        );
        assert_eq!(state.parameters, before);
    }
}
