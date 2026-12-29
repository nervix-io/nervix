//! Complete current-value round trips and parameter boundary refusals.

use std::time::Duration;

use meticulous::OptionExt as _;
use strum::IntoEnumIterator as _;

use super::*;

fn parameters(input: &[u8; 384]) -> ClusterParameterValues {
    let generated = nervix_arbitrary::Arbitrary::new(input, nervix_arbitrary::Domain::Vocabulary)
        .cluster_parameter_values();
    ClusterParameterValues::resolve(ClusterParameterSeedValues {
        forced_recovery_budget: Some(generated.forced_recovery_budget()),
        ownership_handoff_poll_interval: Some(generated.ownership_handoff_poll_interval()),
        runtime_readiness_propagation_bound: Some(generated.runtime_readiness_propagation_bound()),
        licensing_request_timeout: Some(generated.licensing_request_timeout()),
        licensing_retry_backoff_max: Some(generated.licensing_retry_backoff_max()),
        licensing_stream_idle_timeout: Some(generated.licensing_stream_idle_timeout()),
        password_iterations: Some(generated.password_iterations()),
        node_unavailability_timeout: Some(generated.node_unavailability_timeout()),
        remote_ack_alive_interval: Some(generated.remote_ack_alive_interval()),
        remote_ack_sweep_interval: Some(generated.remote_ack_sweep_interval()),
        remote_relay_total_timeout: Some(generated.remote_relay_total_timeout()),
        domain_drain_timeout: Some(generated.domain_drain_timeout()),
        entity_gate_deadline: Some(generated.entity_gate_deadline()),
        transaction_idle_timeout: Some(generated.transaction_idle_timeout()),
        transaction_tombstone_retention: Some(generated.transaction_tombstone_retention()),
        command_retry_validity: Some(generated.command_retry_validity()),
        state_snapshot_interval: Some(generated.state_snapshot_interval()),
        transaction_max_statements: Some(generated.transaction_max_statements()),
        transaction_max_source_bytes: Some(generated.transaction_max_source_bytes()),
        transaction_max_open: Some(generated.transaction_max_open()),
        command_execution_capacity: Some(generated.command_execution_capacity()),
        replica_count: Some(generated.replica_count()),
        resource_max_archive_bytes: Some(generated.resource_max_archive_bytes()),
        resource_max_extracted_bytes: Some(generated.resource_max_extracted_bytes()),
        resource_max_file_count: Some(generated.resource_max_file_count()),
        max_batch_messages: Some(generated.max_batch_messages()),
        client_producer_session_bytes: Some(generated.client_producer_session_bytes()),
        client_consumer_session_bytes: Some(generated.client_consumer_session_bytes()),
        udf_code_bytes: Some(generated.udf_code_bytes()),
        udf_compile_budget: Some(generated.udf_compile_budget()),
        entity_labels_max_count: Some(generated.entity_labels_max_count()),
        entity_labels_max_key_bytes: Some(generated.entity_labels_max_key_bytes()),
        entity_labels_max_value_bytes: Some(generated.entity_labels_max_value_bytes()),
        entity_labels_max_bytes: Some(generated.entity_labels_max_bytes()),
        http_header_bytes: Some(generated.http_header_bytes()),
        http_header_fields: Some(generated.http_header_fields()),
        endpoint_websocket_max_message_bytes: Some(
            generated.endpoint_websocket_max_message_bytes(),
        ),
        endpoint_websocket_max_frame_bytes: Some(generated.endpoint_websocket_max_frame_bytes()),
        client_batch_rows: Some(generated.client_batch_rows()),
        tls_cipher_suites: Some(generated.tls_cipher_suites()),
        tls_key_exchange_groups: Some(generated.tls_key_exchange_groups()),
    })
    .assured("the shared generator supplies values within every definition's bounds")
}

#[test]
fn bolero_cluster_parameter_records_preserve_every_value() {
    bolero::check!().with_type::<[u8; 384]>().for_each(|input| {
        let original = parameters(input);
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&original)
            .assured("the bounded current parameter record is serializable");
        let decoded: ClusterParameterValues = rkyv::from_bytes::<_, rkyv::rancor::Error>(&bytes)
            .assured("a complete valid current parameter record decodes");
        assert_eq!(decoded, original);
        let json =
            serde_json::to_vec(&original).assured("all parameter values have JSON encodings");
        let decoded: ClusterParameterValues = serde_json::from_slice(&json)
            .assured("the JSON encoding preserves every valid parameter value");
        assert_eq!(decoded, original);
        let raw_revision = u64::from_le_bytes(
            input[..8]
                .try_into()
                .assured("the fixed input contains eight revision bytes"),
        );
        let record = ClusterParameterRecord {
            revision: std::num::NonZeroU64::new(raw_revision.max(1))
                .assured("the generator produces a positive revision"),
            values: original,
        };
        let bytes =
            rkyv::to_bytes::<rkyv::rancor::Error>(&record).assured("the complete record archives");
        assert_eq!(
            rkyv::from_bytes::<ClusterParameterRecord, rkyv::rancor::Error>(&bytes)
                .assured("the complete record recovers"),
            record
        );
        let json =
            serde_json::to_vec(&record).assured("the complete record has a JSON publication");
        assert_eq!(
            serde_json::from_slice::<ClusterParameterRecord>(&json)
                .assured("the complete publication decodes"),
            record
        );
        let publication = ClusterParameterPublication::new(record)
            .install(record)
            .assured("one record is a coherent applied publication");
        let json = serde_json::to_vec(&publication)
            .assured("the publication encodes all committed and running values");
        assert_eq!(
            serde_json::from_slice::<ClusterParameterPublication>(&json)
                .assured("the coherent publication decodes"),
            publication
        );
    });
}

#[test]
fn every_duration_refuses_zero_at_its_definition_boundary() {
    let current = ClusterParameterValues::default();
    let changes = [
        ClusterParameterChange::LicensingRequestTimeout(Duration::ZERO),
        ClusterParameterChange::LicensingRetryBackoffMax(Duration::ZERO),
        ClusterParameterChange::LicensingStreamIdleTimeout(Duration::ZERO),
        ClusterParameterChange::RemoteAckAliveInterval(Duration::ZERO),
        ClusterParameterChange::RemoteAckSweepInterval(Duration::ZERO),
        ClusterParameterChange::RemoteRelayTotalTimeout(Duration::ZERO),
        ClusterParameterChange::ForcedRecoveryBudget(Duration::ZERO),
        ClusterParameterChange::OwnershipHandoffPollInterval(Duration::ZERO),
        ClusterParameterChange::RuntimeReadinessPropagationBound(Duration::ZERO),
        ClusterParameterChange::NodeUnavailabilityTimeout(Duration::ZERO),
        ClusterParameterChange::DomainDrainTimeout(Duration::ZERO),
        ClusterParameterChange::EntityGateDeadline(Duration::ZERO),
        ClusterParameterChange::TransactionIdleTimeout(Duration::ZERO),
        ClusterParameterChange::TransactionTombstoneRetention(Duration::ZERO),
        ClusterParameterChange::CommandRetryValidity(Duration::ZERO),
        ClusterParameterChange::StateSnapshotInterval(Duration::ZERO),
        ClusterParameterChange::UdfCompileBudget(Duration::ZERO),
    ];
    for change in changes {
        let parameter = change.parameter();
        let updates = ClusterParameterUpdates::try_from(vec![change])
            .assured("one assignment is nonempty and unique");
        let refused = current
            .changed(&updates)
            .expect_err("a positive duration cannot become zero");
        assert_eq!(
            refused.current_context(),
            &ClusterParameterError::NonPositiveDuration { parameter }
        );
    }
}

#[test]
fn compact_parameters_preserve_count_and_full_width_byte_boundaries() {
    let count = u64::from(u32::MAX);
    let values = ClusterParameterValues::resolve(ClusterParameterSeedValues {
        transaction_max_statements: Some(count),
        transaction_max_open: Some(count),
        command_execution_capacity: Some(count),
        replica_count: Some(count),
        max_batch_messages: Some(count),
        client_batch_rows: Some(count),
        http_header_fields: Some(HttpHeaderFields::MAXIMUM),
        password_iterations: Some(PasswordIterations::MAXIMUM),
        transaction_max_source_bytes: Some(u64::MAX),
        resource_max_file_count: Some(u64::MAX),
        resource_max_archive_bytes: Some(u64::MAX),
        resource_max_extracted_bytes: Some(u64::MAX),
        ..Default::default()
    })
    .assured("each semantic boundary remains accepted");
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&values).assured("current values archive");
    assert_eq!(
        rkyv::from_bytes::<ClusterParameterValues, rkyv::rancor::Error>(&bytes)
            .assured("current values recover without narrowing"),
        values
    );
    assert_eq!(
        serde_json::from_value::<ClusterParameterValues>(
            serde_json::to_value(values).assured("current values encode as JSON"),
        )
        .assured("JSON keeps semantic values"),
        values
    );
    assert_eq!(values.transaction_max_statements(), count);
    assert_eq!(values.resource_max_archive_bytes(), u64::MAX);
}

#[test]
fn assignments_have_one_semantic_identity_and_current_literal_family() {
    let current = ClusterParameterValues::default();
    assert_eq!(
        current.described().len(),
        ClusterParameterKey::iter().count()
    );
    for described in current.described() {
        assert!(!described.value.is_empty());
        assert_eq!(
            described.parameter.keyword(),
            described
                .parameter
                .setting_name()
                .replace('-', "_")
                .to_ascii_uppercase()
        );
    }
    let error = ClusterParameterUpdates::try_from(Vec::new())
        .expect_err("an update requires an assignment");
    assert_eq!(error.current_context(), &ClusterParameterError::Empty);
    let error = ClusterParameterUpdates::try_from(vec![
        ClusterParameterChange::ReplicaCount(1),
        ClusterParameterChange::ReplicaCount(2),
    ])
    .expect_err("one parameter has one value in a transition");
    assert_eq!(
        error.current_context(),
        &ClusterParameterError::Duplicate {
            parameter: ClusterParameterKey::ReplicaCount
        }
    );
}

#[test]
fn a_rejected_transition_leaves_every_current_value_intact() {
    let original = parameters(&[17; 384]);
    let updates = ClusterParameterUpdates::try_from(vec![
        ClusterParameterChange::NodeUnavailabilityTimeout(Duration::from_secs(21)),
        ClusterParameterChange::CommandRetryValidity(Duration::ZERO),
    ])
    .assured("the two assignments name different parameters");
    assert!(original.changed(&updates).is_err());
    assert_eq!(original, parameters(&[17; 384]));
}

#[test]
fn decoded_duration_values_cross_the_same_positive_boundary() {
    let current = ClusterParameterValues::default();
    let mut encoded =
        serde_json::to_value(current).assured("all current parameters have JSON encodings");
    encoded["state_snapshot_interval"] = serde_json::json!({"secs": 0, "nanos": 0});
    let error = serde_json::from_value::<ClusterParameterValues>(encoded)
        .expect_err("a stored zero snapshot interval has no valid parameter value");
    assert!(
        error
            .to_string()
            .contains("runtime-state-snapshot-interval must be greater than zero")
    );
}

#[test]
fn delayed_observations_and_installations_preserve_the_newest_coherent_revision() {
    let first = ClusterParameterRecord {
        revision: std::num::NonZeroU64::MIN,
        values: ClusterParameterValues::default(),
    };
    let next = ClusterParameterRecord {
        revision: std::num::NonZeroU64::new(2).assured("the second revision is positive"),
        values: parameters(&[23; 384]),
    };
    let publication = ClusterParameterPublication::new(first)
        .observe(next)
        .assured("the next commit advances policy")
        .install(first)
        .assured("an admitted installation may finish behind the next commit");
    assert_eq!(publication.committed(), next);
    assert_eq!(publication.running(), Some(first));
    let publication = publication
        .install(next)
        .assured("catch-up installs the next commit")
        .observe(first)
        .assured("a delayed observation is harmless")
        .install(first)
        .assured("a delayed installation cannot regress running policy");
    assert_eq!(publication.committed(), next);
    assert_eq!(publication.running(), Some(next));
    let contradictory = ClusterParameterRecord {
        values: first.values,
        ..next
    };
    assert_eq!(
        publication.observe(contradictory),
        Err(ClusterParameterPublicationError::RevisionMismatch {
            revision: next.revision
        })
    );
    assert_eq!(next.catch_up(first), Ok(ClusterParameterCatchUp::Pending));
    assert_eq!(first.catch_up(next), Ok(ClusterParameterCatchUp::Ready));
    assert!(
        serde_json::from_value::<ClusterParameterPublication>(serde_json::json!({
            "committed": first, "running": next
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<ClusterParameterPublication>(serde_json::json!({
            "committed": next, "running": contradictory
        }))
        .is_err()
    );
}

#[test]
fn remote_ack_timing_changes_are_one_coherent_atomic_group() {
    let current = ClusterParameterValues::default();
    let updates = ClusterParameterUpdates::try_from(vec![
        ClusterParameterChange::RemoteAckAliveInterval(Duration::from_millis(1)),
        ClusterParameterChange::RemoteAckSweepInterval(Duration::from_millis(1)),
        ClusterParameterChange::RemoteRelayTotalTimeout(Duration::from_millis(50)),
    ])
    .assured("one assignment per timing");
    let committed = current
        .changed(&updates)
        .assured("the complete group is coherent");
    // A sweep interval must divide the total timeout, whichever of the two an assignment changes.
    let invalid = [
        ClusterParameterChange::RemoteAckSweepInterval(Duration::from_millis(3)),
        ClusterParameterChange::RemoteRelayTotalTimeout(Duration::from_micros(2500)),
    ];
    for change in invalid {
        let updates = ClusterParameterUpdates::try_from(vec![change]).assured("one assignment");
        assert!(committed.changed(&updates).is_err());
        assert_eq!(
            committed.remote_ack_sweep_interval(),
            Duration::from_millis(1)
        );
        assert_eq!(
            committed.remote_relay_total_timeout(),
            Duration::from_millis(50)
        );
    }
}

#[test]
fn websocket_receive_assembly_must_fit_each_node() {
    let values = ClusterParameterValues::resolve(ClusterParameterSeedValues {
        endpoint_websocket_max_message_bytes: Some(64 * 1024),
        endpoint_websocket_max_frame_bytes: Some(16 * 1024),
        ..Default::default()
    })
    .assured("these limits describe a bounded receive");
    let node = crate::ClusterNodeName::parse("node-2").assured("fixture name");
    let peak = 144 * 1024;
    assert_eq!(values.endpoint_websocket_receive_bytes(), peak);
    values
        .validate_endpoint_websocket_data(&node, peak)
        .assured("Data can hold a complete receive at the exact bound");
    let refusal = values
        .validate_endpoint_websocket_data(&node, peak - 1)
        .expect_err("the whole receive cannot fit");
    assert_eq!(
        refusal.current_context(),
        &ClusterParameterError::EndpointWebsocketReceiveCapacity {
            node,
            required: peak,
            available: peak - 1,
        }
    );
}

#[test]
fn lifecycle_policy_fits_each_local_shutdown_budget_independently() {
    let node = crate::ClusterNodeName::parse("node-1").assured("fixture name");
    let values = ClusterParameterValues::default();
    values
        .validate_runtime_budget(&node, crate::ShutdownSettings::default().capabilities())
        .assured("default lifecycle policy fits");
    assert!(
        values
            .validate_runtime_budget(
                &node,
                crate::ShutdownCapabilities {
                    shutdown_timeout: Duration::from_secs(29),
                    fatal_shutdown_timeout: Duration::ZERO,
                    task_grace_period: Duration::from_secs(2),
                }
            )
            .is_err()
    );
    let updates =
        ClusterParameterUpdates::try_from(vec![ClusterParameterChange::EntityGateDeadline(
            Duration::from_secs(40),
        )])
        .assured("one assignment");
    let values = values
        .changed(&updates)
        .assured("the gate need not be shorter than the domain drain");
    values
        .validate_runtime_budget(
            &node,
            crate::ShutdownCapabilities {
                shutdown_timeout: Duration::from_secs(40),
                fatal_shutdown_timeout: Duration::ZERO,
                task_grace_period: Duration::from_secs(2),
            },
        )
        .assured("both policies fit the node");
}

#[test]
fn resource_quotas_fit_each_node_database_volume_independently() {
    const GIB: u64 = 1 << 30;
    let node = crate::ClusterNodeName::parse("node-2").assured("fixture name");
    let values = ClusterParameterValues::default();
    let extracted = values.resource_max_extracted_bytes();
    assert_eq!(values.resource_max_archive_bytes(), 4 * GIB);
    assert_eq!(extracted, 16 * GIB);

    values
        .validate_resource_volume(&node, extracted)
        .assured("a volume exactly as large as each quota holds it");
    assert_eq!(values.resource_quota_beyond_volume(extracted), None);
    assert_eq!(
        values.resource_quota_beyond_volume(8 * GIB),
        Some(ResourceQuotaBeyondVolume {
            parameter: ClusterParameterKey::ResourceMaxExtractedBytes,
            quota: extracted,
        }),
        "the archive quota fits, so the extracted quota is the one beyond the volume"
    );
    assert_eq!(
        values.resource_quota_beyond_volume(GIB),
        Some(ResourceQuotaBeyondVolume {
            parameter: ClusterParameterKey::ResourceMaxArchiveBytes,
            quota: 4 * GIB,
        }),
        "the archive quota is judged first"
    );

    let refused = values
        .validate_resource_volume(&node, 8 * GIB)
        .err()
        .assured("an extracted quota above the volume is refused");
    assert_eq!(
        refused.current_context(),
        &ClusterParameterError::NodeVolume {
            parameter: ClusterParameterKey::ResourceMaxExtractedBytes,
            node: node.clone(),
            requested: extracted,
            available: 8 * GIB,
        }
    );
    assert_eq!(
        refused.current_context().to_string(),
        "resource-max-extracted-bytes (16GiB) exceeds node 'node-2' database volume (8GiB)"
    );

    let updates = ClusterParameterUpdates::try_from(vec![
        ClusterParameterChange::ResourceMaxArchiveBytes(GIB),
        ClusterParameterChange::ResourceMaxExtractedBytes(2 * GIB),
    ])
    .assured("two assignments");
    let lowered = values
        .changed(&updates)
        .assured("smaller quotas are valid parameters");
    lowered
        .validate_resource_volume(&node, 2 * GIB)
        .assured("both lowered quotas fit a 2 GiB volume");
}

#[test]
fn the_unavailability_timeout_exceeds_each_node_health_probe_round() {
    let node = crate::ClusterNodeName::parse("node-2").assured("fixture name");
    let values = ClusterParameterValues::default();
    assert_eq!(
        values.node_unavailability_timeout(),
        Duration::from_secs(10)
    );
    assert_eq!(ProbeTimeout::default_value(&values), Duration::from_secs(1));

    values
        .validate_health_probe_interval(&node, crate::HealthProbeInterval::DEFAULT)
        .assured("default one-second rounds fit the default ten-second timeout");
    values
        .validate_health_probe_interval(&node, Duration::from_secs(9) - Duration::from_nanos(1))
        .assured("a round that ends one nanosecond before the timeout fits");

    let refused = values
        .validate_health_probe_interval(&node, Duration::from_secs(9))
        .err()
        .assured("a round exactly as long as the timeout leaves no fresh observation");
    assert_eq!(
        refused.current_context(),
        &ClusterParameterError::NodeHealthProbeInterval {
            node: node.clone(),
            timeout: Duration::from_secs(10),
            health_probe_interval: Duration::from_secs(9),
            probe_timeout: Duration::from_secs(1),
        }
    );
    assert_eq!(
        refused.current_context().to_string(),
        "node-unavailability-timeout (10s) must exceed node 'node-2' \
         control-plane-health-probe-interval (9s) plus probe-timeout (1s), a tenth of \
         node-unavailability-timeout"
    );
    assert!(
        values
            .validate_health_probe_interval(&node, Duration::MAX)
            .is_err(),
        "an interval whose round overflows a duration cannot fit any timeout"
    );

    let updates =
        ClusterParameterUpdates::try_from(vec![ClusterParameterChange::NodeUnavailabilityTimeout(
            Duration::from_secs(1),
        )])
        .assured("one assignment");
    let lowered = values
        .changed(&updates)
        .assured("one second is a valid timeout on its own");
    let refused = lowered
        .validate_health_probe_interval(&node, crate::HealthProbeInterval::DEFAULT)
        .err()
        .assured("a one-second timeout cannot hold a one-second round and its probe");
    assert_eq!(
        refused.current_context(),
        &ClusterParameterError::NodeHealthProbeInterval {
            node: node.clone(),
            timeout: Duration::from_secs(1),
            health_probe_interval: crate::HealthProbeInterval::DEFAULT,
            probe_timeout: Duration::from_millis(100),
        }
    );
    lowered
        .validate_health_probe_interval(&node, Duration::from_millis(899))
        .assured("899ms rounds and a 100ms probe end inside one second");

    let updates =
        ClusterParameterUpdates::try_from(vec![ClusterParameterChange::NodeUnavailabilityTimeout(
            Duration::from_nanos(5),
        )])
        .assured("one assignment");
    let shortest = values
        .changed(&updates)
        .assured("five nanoseconds is a positive timeout");
    assert_eq!(
        ProbeTimeout::default_value(&shortest),
        Duration::from_nanos(1),
        "the probe timeout keeps its one-nanosecond floor"
    );
    shortest
        .validate_health_probe_interval(&node, Duration::from_nanos(3))
        .assured("five nanoseconds exceed three plus the one-nanosecond probe");
    assert!(
        shortest
            .validate_health_probe_interval(&node, Duration::from_nanos(4))
            .is_err(),
        "the check adds the floored probe timeout, not a zero tenth"
    );
}

#[test]
fn bounded_durations_preserve_nanoseconds_at_both_ends_of_their_domain() {
    let definitions: [fn(Duration) -> ClusterParameterChange; 14] = [
        ClusterParameterChange::LicensingRequestTimeout,
        ClusterParameterChange::LicensingRetryBackoffMax,
        ClusterParameterChange::LicensingStreamIdleTimeout,
        ClusterParameterChange::ForcedRecoveryBudget,
        ClusterParameterChange::OwnershipHandoffPollInterval,
        ClusterParameterChange::RuntimeReadinessPropagationBound,
        ClusterParameterChange::NodeUnavailabilityTimeout,
        ClusterParameterChange::DomainDrainTimeout,
        ClusterParameterChange::EntityGateDeadline,
        ClusterParameterChange::TransactionIdleTimeout,
        ClusterParameterChange::TransactionTombstoneRetention,
        ClusterParameterChange::CommandRetryValidity,
        ClusterParameterChange::StateSnapshotInterval,
        ClusterParameterChange::UdfCompileBudget,
    ];
    let maximum = Duration::from_secs(u64::from(u32::MAX));
    for value in [
        Duration::from_nanos(1),
        Duration::from_secs(3600) + Duration::from_nanos(17),
        maximum - Duration::from_nanos(1),
        maximum,
    ] {
        let updates = ClusterParameterUpdates::try_from(
            definitions.map(|definition| definition(value)).to_vec(),
        )
        .assured("the complete duration assignment has unique parameter identities");
        let original = ClusterParameterValues::default()
            .changed(&updates)
            .assured("the duration is in the positive bounded domain");
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&original)
            .assured("the complete current policy archives");
        let restored: ClusterParameterValues = rkyv::from_bytes::<_, rkyv::rancor::Error>(&bytes)
            .assured("all checked current durations restore");
        assert_eq!(restored, original);
        let json =
            serde_json::to_value(original).assured("the current public duration fields encode");
        assert_eq!(
            json["forced_recovery_budget"],
            serde_json::json!({"secs": value.as_secs(), "nanos": value.subsec_nanos()})
        );
        assert_eq!(
            serde_json::from_value::<ClusterParameterValues>(json)
                .assured("the complete public policy decodes"),
            original
        );
        for change in updates.iter() {
            let described = restored
                .described()
                .into_iter()
                .find(|field| field.parameter == change.parameter())
                .assured("every assigned duration is described");
            assert_eq!(described.value, change.value_text());
        }
    }
}

#[test]
fn a_compact_duration_refusal_keeps_its_integer_conversion_cause() {
    let refusal = crate::ClusterParameterDuration::try_from(Duration::MAX)
        .expect_err("the external duration cannot fit the nanosecond scalar");
    assert!(refusal.contains::<crate::ClusterParameterDurationError>());
    assert!(refusal.contains::<std::num::TryFromIntError>());
}

#[test]
fn bounded_counts_preserve_their_complete_public_and_stored_value_domains() {
    /// A count parameter, the field its public form stores it under and its admitted domain. The
    /// stored field is the value's identity in the published policy, independent of the option
    /// name an operator writes, so a renamed option keeps it.
    struct CountDefinition {
        change: fn(u64) -> ClusterParameterChange,
        stored_field: &'static str,
        minimum: u64,
        maximum: u64,
    }
    let definitions = [
        CountDefinition {
            change: ClusterParameterChange::TransactionMaxStatements,
            stored_field: "transaction_max_statements",
            minimum: 0,
            maximum: u64::from(u32::MAX),
        },
        CountDefinition {
            change: ClusterParameterChange::TransactionMaxOpen,
            stored_field: "transaction_max_open",
            minimum: 0,
            maximum: u64::from(u32::MAX),
        },
        CountDefinition {
            change: ClusterParameterChange::CommandExecutionCapacity,
            stored_field: "command_execution_capacity",
            minimum: 1,
            maximum: u64::from(u32::MAX),
        },
        CountDefinition {
            change: ClusterParameterChange::ReplicaCount,
            stored_field: "replica_count",
            minimum: 0,
            maximum: u64::from(u32::MAX),
        },
        CountDefinition {
            change: ClusterParameterChange::MaxBatchMessages,
            stored_field: "max_batch_messages",
            minimum: 1,
            maximum: u64::from(u32::MAX),
        },
        CountDefinition {
            change: ClusterParameterChange::HttpHeaderFields,
            stored_field: "http_header_fields",
            minimum: 1,
            maximum: HttpHeaderFields::MAXIMUM,
        },
        CountDefinition {
            change: ClusterParameterChange::ClientBatchRows,
            stored_field: "client_batch_rows",
            minimum: 1,
            maximum: u64::from(u32::MAX),
        },
        CountDefinition {
            change: ClusterParameterChange::PasswordIterations,
            stored_field: "password_iterations",
            minimum: PasswordIterations::MINIMUM,
            maximum: PasswordIterations::MAXIMUM,
        },
    ];
    for CountDefinition {
        change: definition,
        stored_field,
        minimum,
        maximum,
    } in definitions
    {
        for value in [minimum, minimum + (maximum - minimum) / 2, maximum] {
            let change = definition(value);
            let parameter = change.parameter();
            let updates = ClusterParameterUpdates::try_from(vec![change.clone()])
                .assured("one current parameter assignment is unique");
            let original = ClusterParameterValues::default()
                .changed(&updates)
                .assured("the complete admitted count domain remains representable");
            let json = serde_json::to_value(original).assured("current policy has a JSON form");
            assert_eq!(json[stored_field], value);
            assert_eq!(
                serde_json::from_value::<ClusterParameterValues>(json)
                    .assured("the public boundary accepts every admitted count"),
                original
            );
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&original)
                .assured("the complete policy stores without allocation inside its values");
            assert_eq!(
                rkyv::from_bytes::<ClusterParameterValues, rkyv::rancor::Error>(&bytes)
                    .assured("the stored boundary retains every admitted count"),
                original
            );
            let restored = original
                .assignments()
                .iter()
                .find(|value| value.parameter() == parameter)
                .cloned()
                .assured("every current parameter has an assignment");
            assert_eq!(restored, change);
        }
        let updates = ClusterParameterUpdates::try_from(vec![definition(maximum + 1)])
            .assured("one out-of-range assignment is unique");
        let refusal = ClusterParameterValues::default()
            .changed(&updates)
            .expect_err("the definition refuses counts beyond its existing range");
        assert!(matches!(
            refusal.current_context(),
            ClusterParameterError::OutOfRange { .. }
        ));
    }
}

/// A delivery's relay channel rotates at its total admission budget and its receiver keeps the
/// channel for twice that budget, so a sender always resumes a channel its receiver still holds.
#[test]
fn a_relay_channel_rotates_before_its_retention_ends() {
    let default_budget = RemoteAckTiming::default().remote_relay_total_timeout;
    for budget in [
        Duration::from_millis(50),
        default_budget,
        Duration::from_secs(u64::from(u32::MAX)),
    ] {
        let timing = RemoteAckTiming {
            remote_relay_total_timeout: budget,
            ..RemoteAckTiming::default()
        };
        assert_eq!(timing.relay_channel_idle_rotation(), budget);
        assert_eq!(timing.relay_channel_retention(), budget * 2);
        assert!(timing.relay_channel_idle_rotation() < timing.relay_channel_retention());
    }
}
