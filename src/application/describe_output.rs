//! The text a describe or show command prints.
//!
//! Layer: control plane.
//!
//! - **Owns.** Rendering one model, one runtime report or one placement plan as the lines a client
//!   displays, and the envelopes that carry those reports between nodes.
//! - **Depends on.** The Models and the runtime reports it renders.
//! - **Must not know.** Where the values it renders were gathered.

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

use ahash::HashSet;
use arch_into::ArchInto;
use meticulous::ResultExt as _;
use nervix_dataflow_graph::{DataflowNodeHealth, DataflowNodeStatus};
use nervix_interconnect::{
    DataflowNodeStatusEnvelope, DecodeRefuserEnvelope, DecodeRejectionEnvelope,
    IngestorDescribeEnvelope, LookupDescribeEnvelope, TransportPositionEnvelope,
};
use nervix_models::{
    CanonicalPlexusError, ClusterNodeName, ConnectorKind, CreateCorrelator, CreateDeduplicator,
    CreateEmitter, CreateEndpoint, CreateIngestor, CreateJunction, CreateReingestor,
    CreateReorderer, CreateWindowProcessor, EmitterBody, EmitterPayloadPresentation, ErrorArms,
    FieldPath, HeaderModel, HttpBodyReading, IcebergTableEmitter, IngestTimestampSource,
    IngestorEntity, IngestorInput, KafkaIngestor, KafkaOffsetMode, KafkaTopicIngestor, Model,
    ModelKind, ModelName, NodeParametrization, NodeRef, NodeSchedule, NodeUnitRef,
    OwnershipStateComponent, PlacementName, PlacementPolicy, ProcessorInputs, ProcessorOutputs,
    RequestedResourceVersion, ResourceDescription, ResourceEntryContent, ResourceManifestEntry,
    ResourceUsage, ResourceVersionEntries, Unit, UnitKind, WasmUnitStateInspection,
    expression_to_plexus,
};
use nervix_vm::window::{
    WindowAggregateDemand, WindowAggregateFunction, WindowAggregateInvocation,
    WindowAggregateProgram, WindowArguments,
};
use sorted_vec::SortedSet;

use crate::{
    registry::{
        PlacementEndpointPairPlan, PlacementPlan, PlacementRequireGroupPlan, PlacementRulePlan,
        placement_members,
    },
    runtime::{
        DataflowNodeTransientState, DecodeRefuser, DecodeRejection,
        IngestorDescribe as RuntimeIngestorDescribe, TransportPosition,
    },
};

/// The `source:` lines of an ingestor unit's rate-limit counters, in the families' own names.
fn format_rate_limit_counter_lines(
    totals: &crate::runtime::IngestorRateLimitTotals,
) -> [String; 5] {
    [
        format!(
            "nervix_ingestor_rate_limit_held_total: {}",
            totals.held_total
        ),
        format!(
            "nervix_ingestor_rate_limit_throttled_total: {}",
            totals.throttled_total
        ),
        format!(
            "nervix_ingestor_rate_limit_hold_seconds_total: {}",
            format_millis_as_seconds(totals.hold_millis_total)
        ),
        format!(
            "nervix_ingestor_rate_limit_rejected_total: {}",
            totals.rejected_total
        ),
        format!(
            "nervix_ingestor_rate_limit_program_rejections_total: {}",
            totals.program_rejections_total
        ),
    ]
}

/// Milliseconds as seconds with their three decimals, as a seconds counter reads.
fn format_millis_as_seconds(millis: u64) -> String {
    let seconds = millis / 1000;
    let fraction = millis % 1000;
    format!("{seconds}.{fraction:03}")
}

pub(in crate::application) fn runtime_ingestor_describe_to_envelope(
    summary: RuntimeIngestorDescribe,
    metrics: Vec<String>,
) -> IngestorDescribeEnvelope {
    IngestorDescribeEnvelope {
        source_metrics: summary.source_metrics,
        running: summary.running,
        ready: summary.ready,
        quiesce_state: summary.quiesce_state,
        quiesce_buffered_records: summary.quiesce_counters.buffered_records.arch_into(),
        quiesce_buffered_bytes: summary.quiesce_counters.buffered_bytes.arch_into(),
        quiesce_dropped_total: summary.quiesce_counters.dropped_total,
        quiesce_rejected_total: summary.quiesce_counters.rejected_total,
        transport_redeliveries_total: summary.transport_redeliveries_total,
        decode_rejections_total: summary.decode_rejections_total,
        last_decode_rejection: summary
            .last_decode_rejection
            .map(decode_rejection_to_envelope),
        oversized_payloads_total: summary.oversized_payloads_total,
        memory_backpressure_paused: summary.memory_backpressure_paused,
        connection_error: summary.connection_error,
        misconfigured: summary.misconfigured,
        reconnect_backoff: summary.reconnect_backoff,
        reconnect_wait_millis: summary.reconnect_wait_millis,
        server_backoff: summary.server_backoff,
        kafka_domain_offsets: summary.kafka_domain_offsets.map(|kafka| {
            nervix_interconnect::KafkaDomainOffsetDescribeEnvelope {
                topic: kafka.topic,
                instances: kafka.instances,
                observed_partitions: kafka.observed_partitions,
                rebalance_epoch: kafka.rebalance_epoch,
                instance_assignments: kafka.instance_assignments,
            }
        }),
        client_producers: summary.client_producers.map(|gauges| {
            nervix_interconnect::ClientProducersDescribeEnvelope {
                producers: gauges.producers,
                forwarded_producers: gauges.forwarded_producers,
                outstanding_batches: gauges.outstanding_batches,
                outstanding_bytes: gauges.outstanding_bytes,
                admitted_batches: gauges.admitted_batches,
            }
        }),
        rate_limit: summary.rate_limit.map(|totals| {
            nervix_interconnect::IngestorRateLimitDescribeEnvelope {
                held_total: totals.held_total,
                throttled_total: totals.throttled_total,
                hold_millis_total: totals.hold_millis_total,
                rejected_total: totals.rejected_total,
                program_rejections_total: totals.program_rejections_total,
            }
        }),
        metrics,
    }
}

pub(in crate::application) fn runtime_ingestor_describe_from_envelope(
    summary: IngestorDescribeEnvelope,
) -> (RuntimeIngestorDescribe, Vec<String>) {
    (
        RuntimeIngestorDescribe {
            source_metrics: summary.source_metrics,
            running: summary.running,
            ready: summary.ready,
            quiesce_state: summary.quiesce_state,
            quiesce_counters: crate::runtime::IngestorQuiesceCounters {
                buffered_records: summary.quiesce_buffered_records.arch_into(),
                buffered_bytes: summary.quiesce_buffered_bytes.arch_into(),
                dropped_total: summary.quiesce_dropped_total,
                rejected_total: summary.quiesce_rejected_total,
            },
            transport_redeliveries_total: summary.transport_redeliveries_total,
            decode_rejections_total: summary.decode_rejections_total,
            last_decode_rejection: summary
                .last_decode_rejection
                .map(decode_rejection_from_envelope),
            oversized_payloads_total: summary.oversized_payloads_total,
            memory_backpressure_paused: summary.memory_backpressure_paused,
            connection_error: summary.connection_error,
            misconfigured: summary.misconfigured,
            reconnect_backoff: summary.reconnect_backoff,
            reconnect_wait_millis: summary.reconnect_wait_millis,
            server_backoff: summary.server_backoff,
            kafka_domain_offsets: summary.kafka_domain_offsets.map(|kafka| {
                crate::runtime::KafkaDomainOffsetDescribe {
                    topic: kafka.topic,
                    instances: kafka.instances,
                    observed_partitions: kafka.observed_partitions,
                    rebalance_epoch: kafka.rebalance_epoch,
                    instance_assignments: kafka.instance_assignments,
                }
            }),
            client_producers: summary.client_producers.map(|producers| {
                crate::runtime::ClientIngestorGauges {
                    producers: producers.producers,
                    forwarded_producers: producers.forwarded_producers,
                    outstanding_batches: producers.outstanding_batches,
                    outstanding_bytes: producers.outstanding_bytes,
                    admitted_batches: producers.admitted_batches,
                }
            }),
            rate_limit: summary
                .rate_limit
                .map(|totals| crate::runtime::IngestorRateLimitTotals {
                    held_total: totals.held_total,
                    throttled_total: totals.throttled_total,
                    hold_millis_total: totals.hold_millis_total,
                    rejected_total: totals.rejected_total,
                    program_rejections_total: totals.program_rejections_total,
                }),
        },
        summary.metrics,
    )
}

/// The envelope a decode rejection crosses between nodes in.
fn decode_rejection_to_envelope(rejection: DecodeRejection) -> DecodeRejectionEnvelope {
    let mut fields = Vec::with_capacity(rejection.fields.len());
    for field in rejection.fields.iter() {
        fields.push(field.as_str().to_string());
    }
    let position = match rejection.position {
        Some(TransportPosition::Kafka {
            topic,
            partition,
            offset,
        }) => Some(TransportPositionEnvelope::Kafka {
            topic,
            partition,
            offset,
        }),
        Some(TransportPosition::Syslog { peer }) => {
            Some(TransportPositionEnvelope::Syslog { peer })
        }
        None => None,
    };
    let refused_by = match rejection.refused_by {
        DecodeRefuser::Codec(codec) => DecodeRefuserEnvelope::Codec(codec),
        DecodeRefuser::Connector(connector) => DecodeRefuserEnvelope::Connector(connector),
    };
    DecodeRejectionEnvelope {
        reference: rejection.reference.as_u128(),
        refused_by,
        position,
        fields,
        message: rejection.message,
        occurred_at: rejection.occurred_at,
    }
}

/// The decode rejection a node reported in `envelope`.
fn decode_rejection_from_envelope(envelope: DecodeRejectionEnvelope) -> DecodeRejection {
    let mut fields = Vec::with_capacity(envelope.fields.len());
    for field in envelope.fields {
        fields.push(FieldPath::new(field));
    }
    let position = match envelope.position {
        Some(TransportPositionEnvelope::Kafka {
            topic,
            partition,
            offset,
        }) => Some(TransportPosition::Kafka {
            topic,
            partition,
            offset,
        }),
        Some(TransportPositionEnvelope::Syslog { peer }) => {
            Some(TransportPosition::Syslog { peer })
        }
        None => None,
    };
    let refused_by = match envelope.refused_by {
        DecodeRefuserEnvelope::Codec(codec) => DecodeRefuser::Codec(codec),
        DecodeRefuserEnvelope::Connector(connector) => DecodeRefuser::Connector(connector),
    };
    DecodeRejection {
        reference: uuid::Uuid::from_u128(envelope.reference),
        refused_by,
        position,
        fields: SortedSet::from_unsorted(fields),
        message: envelope.message,
        occurred_at: envelope.occurred_at,
    }
}

pub(in crate::application) fn dataflow_node_status_to_envelope(
    health: DataflowNodeHealth,
    transient: DataflowNodeTransientState,
) -> DataflowNodeStatusEnvelope {
    let status = match health.status {
        DataflowNodeStatus::Ok => "OK",
        DataflowNodeStatus::Waiting => "WAITING",
        DataflowNodeStatus::Error => "ERROR",
    };
    DataflowNodeStatusEnvelope {
        status: status.to_string(),
        detail: health.detail,
        transient_error: transient.error,
        misconfigured: transient.misconfigured,
        reconnect_backoff: transient.reconnect_backoff,
        reconnect_wait_millis: health
            .reconnect_wait_millis
            .or(transient.reconnect_wait_millis),
        give_up_wait_millis: transient.give_up_wait_millis,
        server_backoff: transient.server_backoff,
    }
}

pub(in crate::application) fn dataflow_node_status_from_envelope(
    envelope: DataflowNodeStatusEnvelope,
) -> DataflowNodeHealth {
    DataflowNodeHealth {
        status: if envelope.status.eq_ignore_ascii_case("ERROR") {
            DataflowNodeStatus::Error
        } else if envelope.status.eq_ignore_ascii_case("WAITING") {
            DataflowNodeStatus::Waiting
        } else {
            DataflowNodeStatus::Ok
        },
        detail: envelope.detail,
        reconnect_wait_millis: envelope.reconnect_wait_millis,
    }
}

fn format_timestamp_source(source: Option<&IngestTimestampSource>) -> &'static str {
    match source {
        Some(IngestTimestampSource::Now) => "NOW",
        Some(IngestTimestampSource::At(_)) => "AT",
        Some(IngestTimestampSource::AtMetadata(_)) => "AT METADATA",
        None => "-",
    }
}

pub(in crate::application) fn format_millis_duration(millis: u64) -> String {
    humantime::format_duration(Duration::from_millis(millis)).to_string()
}

pub(in crate::application) fn entity_label_line(labels: &nervix_models::EntityLabels) -> String {
    let labels =
        serde_json::to_string(labels).assured("exact metadata maps have string keys and values");
    format!("labels: {labels}")
}

pub(in crate::application) fn append_entity_label_lines(
    lines: &mut Vec<String>,
    labels: &nervix_models::EntityLabels,
) {
    lines.push(entity_label_line(labels));
}

pub(in crate::application) fn format_endpoint_describe_output(
    name: &ModelName,
    endpoint: &CreateEndpoint,
) -> String {
    let mut lines = vec![
        format!("endpoint: {}", name.as_str()),
        format!("kind: {}", endpoint.kind),
        format!("vhost: {}", endpoint.on_vhost.as_str()),
        format!("path: {}", endpoint.path),
    ];
    append_entity_label_lines(&mut lines, &endpoint.labels);
    lines.join("\n")
}

/// The `DESCRIBE INGESTOR` text of one unit of `ingestor`. `body` is how an ingestor that polls
/// an HTTP request reads each answer through its codec, which says what its `MAX BODY SIZE`
/// bounds; every other ingestor has none.
pub(in crate::application) fn format_ingestor_describe_output(
    name: impl Into<ModelName>,
    ingestor: &CreateIngestor,
    ingestor_node: &NodeSchedule,
    unit: Unit,
    summary: &RuntimeIngestorDescribe,
    body: Option<HttpBodyReading>,
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let mut lines = vec![
        format!("ingestor: {}", name.as_str()),
        "kind: INGESTOR".to_string(),
    ];
    if let nervix_models::UnitKind::Instance(index) = unit.kind() {
        let owner = match ingestor_node
            .placement
            .unit(unit)
            .and_then(|placement| placement.execution_node())
        {
            Some(node) => node.as_str(),
            None => "-",
        };
        let status = if summary.quiesce_state.is_some() {
            "quiesced"
        } else if summary.running {
            "running"
        } else {
            "stopped"
        };
        lines.push(format!(
            "instance {index}: node={owner} status={status} ready={}",
            summary.ready
        ));
    }
    lines.extend(ingestor.input.entity_presentation().describe_lines()?);
    lines.push("batch: none".to_owned());
    let mut flush = Vec::new();
    for output in ingestor.output_routes.outputs() {
        let policy = match &output.flush_policy {
            Some(policy) => policy.to_canonical_plexus(),
            None => "none".to_owned(),
        };
        flush.push(format!("{}={policy}", output.relay));
    }
    lines.push(format!(
        "flush: {}",
        if flush.is_empty() {
            "none".to_owned()
        } else {
            flush.join("; ")
        }
    ));
    lines.push(format!(
        "streams: {}",
        ingestor
            .output_routes
            .relays()
            .map(|name| name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    ));
    match &ingestor.input {
        IngestorInput::Transport(transport) => {
            lines.push(format!("codec: {}", transport.codec.as_str()));
        }
        IngestorInput::Client(client) => {
            lines.push(format!("schema: {}", client.schema.as_str()));
        }
    }
    if let Some(body) = body {
        lines.push(format!("body: {body}"));
    }
    lines.extend([
        format!(
            "owner: {}",
            match ingestor_node
                .placement
                .unit(unit)
                .and_then(|placement| placement.execution_node())
            {
                Some(owner) => owner.as_str(),
                None => "-",
            }
        ),
        format!(
            "timestamp: {}",
            format_timestamp_source(ingestor.timestamp_source.as_ref())
        ),
        format!(
            "status: {}",
            if summary.quiesce_state.is_some() {
                "quiesced"
            } else if summary.running {
                "running"
            } else {
                "stopped"
            }
        ),
        format!("ready: {}", if summary.ready { "true" } else { "false" }),
        format!(
            "quiesce state: {}",
            summary.quiesce_state.as_deref().unwrap_or("none")
        ),
        "source:".to_string(),
        format!(
            "nervix_ingestor_quiesce_buffered_records: {}",
            summary.quiesce_counters.buffered_records
        ),
        format!(
            "nervix_ingestor_quiesce_buffered_bytes: {}",
            summary.quiesce_counters.buffered_bytes
        ),
        format!(
            "nervix_ingestor_quiesce_dropped_total: {}",
            summary.quiesce_counters.dropped_total
        ),
        format!(
            "nervix_ingestor_quiesce_rejected_total: {}",
            summary.quiesce_counters.rejected_total
        ),
        format!(
            "nervix_ingestor_transport_redeliveries_total: {}",
            summary.transport_redeliveries_total
        ),
        format!(
            "nervix_ingestor_decode_rejections_total: {}",
            summary.decode_rejections_total
        ),
        format!(
            "nervix_ingestor_oversized_payloads_total: {}",
            summary.oversized_payloads_total
        ),
    ]);
    if let Some(totals) = &summary.rate_limit {
        lines.extend(format_rate_limit_counter_lines(totals));
    }
    lines.extend(
        summary
            .source_metrics
            .iter()
            .map(|line| format!("  {line}")),
    );
    let last_decode_rejection = match summary.last_decode_rejection.as_ref() {
        Some(rejection) => rejection.to_string(),
        None => "-".to_string(),
    };
    lines.push(format!("last decode rejection: {last_decode_rejection}"));
    if let IngestorInput::Client(_) = &ingestor.input {
        lines.extend(format_client_producer_lines(summary));
    }
    lines.extend(format_error_arm_lines("", &ingestor.error_arms)?);
    lines.extend(format_processor_output_lines(&ingestor.output_routes)?);
    let memory_backpressure_state = if summary.memory_backpressure_paused {
        "active"
    } else {
        "inactive"
    };
    lines.push(format!("memory-backpressure: {memory_backpressure_state}"));
    let (transient_error, misconfiguration) = if summary.misconfigured {
        (None, summary.connection_error.as_deref())
    } else {
        (summary.connection_error.as_deref(), None)
    };
    lines.push(format!(
        "transient error: {}",
        transient_error.unwrap_or("-")
    ));
    lines.push(format!(
        "reconnect backoff: {}",
        summary.reconnect_backoff.as_deref().unwrap_or("-")
    ));
    let reconnect_wait = match summary.reconnect_wait_millis {
        Some(millis) => format_millis_duration(millis),
        None => "-".to_string(),
    };
    lines.push(format!("reconnect wait: {reconnect_wait}"));
    // The wait the outside system asked for, which defers a paced ingestor's next poll.
    lines.push(format!(
        "server back-off: {}",
        summary.server_backoff.as_deref().unwrap_or("-")
    ));
    lines.push(format!(
        "misconfigured: {}",
        misconfiguration.unwrap_or("-")
    ));

    if let Some(IngestorEntity::Kafka(KafkaIngestor::Topic(KafkaTopicIngestor {
        offset_mode,
        ..
    }))) = ingestor.input.transport_entity()
    {
        let connector = ConnectorKind::Kafka;
        if let Some(kafka) = summary.kafka_domain_offsets.as_ref() {
            lines.push(format!(
                "{connector} observed partitions: {}",
                kafka
                    .observed_partitions
                    .iter()
                    .map(i32::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            ));
            lines.push(format!(
                "{connector} rebalance epoch: {}",
                kafka.rebalance_epoch
            ));
            for (instance_idx, partitions) in kafka.instance_assignments.iter().enumerate() {
                let rendered = if partitions.is_empty() {
                    "-".to_string()
                } else {
                    partitions
                        .iter()
                        .map(i32::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                };
                lines.push(format!(
                    "{connector} instance {instance_idx} partitions: {rendered}"
                ));
            }
        } else if let KafkaOffsetMode::Domain = offset_mode {
            lines.push(format!("{connector} observed partitions: -"));
            lines.push(format!("{connector} rebalance epoch: 0"));
            for instance_idx in 0..ingestor_node.placement.units.len() {
                lines.push(format!("{connector} instance {instance_idx} partitions: -"));
            }
        }
    }
    lines.push(format!(
        "headers: {}",
        format_header_model(ingestor.input.entity_kind().capabilities().headers)
    ));

    append_entity_label_lines(&mut lines, &ingestor.labels);
    Ok(lines.join("\n"))
}

/// How `DESCRIBE` shows the header model of one side: the model, or `none` where that side's
/// messages carry no transport headers.
fn format_header_model(model: Option<HeaderModel>) -> String {
    match model {
        Some(model) => model.to_string(),
        None => "none".to_string(),
    }
}

/// One line of `SHOW INGESTORS`: the pair the ingestor reads, its schema or codec, the node that
/// executes it and its state, and for a client ingestor whether it admits batches and the
/// producers attached to it. `summary` is `None` when no node executes the ingestor, or when its
/// node could not be asked.
pub(in crate::application) fn format_ingestor_listing_line(
    ingestor: &CreateIngestor,
    owner: &str,
    summary: Option<&RuntimeIngestorDescribe>,
) -> String {
    let mut line = format!(
        "{} from={}",
        ingestor.name.as_str(),
        ingestor.input.source_phrase()
    );
    match &ingestor.input {
        IngestorInput::Transport(transport) => {
            line.push_str(" codec=");
            line.push_str(transport.codec.as_str());
        }
        IngestorInput::Client(client) => {
            line.push_str(" schema=");
            line.push_str(client.schema.as_str());
        }
    }
    let status = match summary {
        Some(summary) if summary.quiesce_state.is_some() => "quiesced",
        Some(summary) if summary.running => "running",
        Some(_) => "stopped",
        None if owner == "-" => "stopped",
        None => "unavailable",
    };
    line.push_str(&format!(" owner={owner} status={status}"));
    if let IngestorInput::Client(_) = &ingestor.input {
        let admission = match summary {
            Some(summary) if summary.running && summary.quiesce_state.is_none() => "open",
            Some(summary) if summary.running => "suspended",
            _ => "-",
        };
        let gauges = match summary {
            Some(summary) => summary.client_producers.unwrap_or_default(),
            None => crate::runtime::ClientIngestorGauges::default(),
        };
        line.push_str(&format!(
            " admission={admission} producers={} outstanding_batches={} outstanding_bytes={} \
             admitted_batches={}",
            gauges.producers,
            gauges.outstanding_batches,
            gauges.outstanding_bytes,
            gauges.admitted_batches
        ));
    }
    line
}

/// Whether a client ingestor admits batches now, and the producers attached to it on the node
/// that executes it.
fn format_client_producer_lines(summary: &RuntimeIngestorDescribe) -> Vec<String> {
    let admission = if !summary.running {
        "-"
    } else if summary.quiesce_state.is_some() {
        "suspended"
    } else {
        "open"
    };
    let gauges = summary.client_producers.unwrap_or_default();
    vec![
        format!("admission: {admission}"),
        format!("producers: {}", gauges.producers),
        format!("forwarded producers: {}", gauges.forwarded_producers),
        format!("outstanding batches: {}", gauges.outstanding_batches),
        format!("outstanding bytes: {}", gauges.outstanding_bytes),
        format!("admitted batches: {}", gauges.admitted_batches),
    ]
}

fn format_node_parametrization(parametrized_by: &NodeParametrization) -> &str {
    match parametrized_by.parametrizer() {
        Some(name) => name.as_str(),
        None => "UNPARAMETRIZED",
    }
}

fn format_route_parametrization(
    parametrization: Option<&nervix_models::RouteParametrization>,
) -> &str {
    match parametrization {
        Some(nervix_models::RouteParametrization::ParametrizedBy { parametrizer, .. }) => {
            parametrizer.as_str()
        }
        Some(nervix_models::RouteParametrization::Unparametrized) => "UNPARAMETRIZED",
        None => "NODE-WIDE",
    }
}

pub(in crate::application) fn append_metrics_lines(
    mut output: String,
    metrics: Vec<String>,
) -> String {
    if metrics.is_empty() {
        return output;
    }
    output.push('\n');
    output.push_str(&metrics.join("\n"));
    output
}

pub(in crate::application) fn format_relay_describe_output(
    relay: &nervix_models::CreateRelay,
    parametrization: &nervix_models::ResolvedParametrization,
    scheduled_node: Option<&NodeSchedule>,
) -> String {
    let mut lines = vec![
        format!("relay: {}", relay.name.as_str()),
        "kind: RELAY".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(scheduled_node));
    lines.extend([
        format!("schema: {}", relay.schema.as_str()),
        format!("parametrized by: {}", {
            if let Some(parametrizer) = relay.parametrization.parametrizer() {
                parametrizer.as_str()
            } else if relay.parametrization.is_unparametrized() {
                "UNPARAMETRIZED"
            } else {
                "-"
            }
        }),
        format!(
            "branch fields: {}",
            if parametrization.is_unparametrized() {
                "-".to_string()
            } else {
                parametrization
                    .field_names()
                    .map(|name| name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        ),
        format!("capacity: {}", relay.buffer),
        format!(
            "materialized state: {}",
            if relay.materialized_state.is_some() {
                "present"
            } else {
                "none"
            }
        ),
    ]);
    if !parametrization.is_unparametrized() {
        lines.push("branch-local describe: use WHERE bindings".to_string());
    }
    append_entity_label_lines(&mut lines, &relay.labels);
    lines.join("\n")
}

fn format_schedule_placement_lines(scheduled_node: Option<&NodeSchedule>) -> Vec<String> {
    if let Some(scheduled_node) = scheduled_node
        && scheduled_node.placement.is_partitioned()
    {
        return format_partition_placement_lines(scheduled_node);
    }
    let placed = scheduled_node.map(NodeSchedule::placed);
    let owner = placement_owner(placed.and_then(|placed| placed.execution_node()));
    let replicas = match placed {
        Some(placed) => placed.placement.replica_nodes(),
        None => Vec::new(),
    };
    let replicas = placement_replicas(replicas, ", ");
    vec![format!("owner: {owner}"), format!("replicas: {replicas}")]
}

/// The owner of a unit as every placement line writes it: `-` while no node executes the unit.
pub(in crate::application) fn placement_owner(owner: Option<&ClusterNodeName>) -> &str {
    match owner {
        Some(owner) => owner.as_str(),
        None => "-",
    }
}

/// The replicas of a unit as every placement line writes them, in order and separated by
/// `separator`: `-` when the unit has none.
pub(in crate::application) fn placement_replicas<'a>(
    replicas: impl IntoIterator<Item = &'a ClusterNodeName>,
    separator: &str,
) -> String {
    let names = replicas
        .into_iter()
        .map(ClusterNodeName::as_str)
        .collect::<Vec<_>>();
    if names.is_empty() {
        "-".to_owned()
    } else {
        names.join(separator)
    }
}

/// The partition count of a partitioned relay, then one line per partition naming its owner and
/// its state replicas, in partition order.
fn format_partition_placement_lines(scheduled_node: &NodeSchedule) -> Vec<String> {
    let units = &scheduled_node.placement.units;
    let mut lines = vec![format!("partitions: {}", units.len())];
    for (unit, scheduled) in units {
        let nervix_models::UnitKind::Partition(partition) = unit.kind() else {
            continue;
        };
        let owner = placement_owner(scheduled_node.placed().unit_execution_node(*unit));
        let replicas = placement_replicas(scheduled.replica_nodes(), ",");
        lines.push(format!(
            "partition {partition}: owner={owner} replicas={replicas}"
        ));
    }
    lines
}

/// One line per error arm with its number, after `owner`, or one line that says there is none.
pub(in crate::application) fn format_error_arm_lines(
    owner: &str,
    arms: &ErrorArms,
) -> error_stack::Result<Vec<String>, CanonicalPlexusError> {
    if arms.is_empty() {
        return Ok(vec![format!("{owner}error arms: none")]);
    }
    let mut lines = Vec::with_capacity(arms.len());
    for (position, arm) in arms.numbered() {
        lines.push(format!(
            "{owner}error arm {position}: {}",
            arm.to_canonical_plexus()?
        ));
    }
    Ok(lines)
}

/// The error arms of every route, after the route's number.
pub(in crate::application) fn format_route_error_arm_lines(
    outputs: &ProcessorOutputs,
) -> error_stack::Result<Vec<String>, CanonicalPlexusError> {
    let mut lines = Vec::new();
    for (index, output) in outputs.outputs().enumerate() {
        lines.extend(format_error_arm_lines(
            &format!("output {index} "),
            &output.error_arms,
        )?);
    }
    Ok(lines)
}

fn format_processor_output_lines(
    outputs: &ProcessorOutputs,
) -> error_stack::Result<Vec<String>, CanonicalPlexusError> {
    let mut lines = Vec::new();
    let output_count = outputs.outputs().count();
    lines.push(format!("outputs: {output_count}"));

    for (index, output) in outputs.routes.iter().enumerate() {
        let flush = match &output.flush_policy {
            Some(nervix_models::FlushPolicy::Each {
                interval,
                max_batch_size,
            }) => format!("{interval} max-batch-size={max_batch_size}"),
            Some(nervix_models::FlushPolicy::Immediate) => "IMMEDIATE".to_string(),
            None => "none".to_string(),
        };
        lines.push(format!(
            "output {index}: into={} construction={} parametrized_by={} flush={flush}",
            output.relay.as_str(),
            if !output.construction.is_empty() {
                "present"
            } else {
                "none"
            },
            format_route_parametrization(output.parametrization.as_ref())
        ));
        lines.extend(format_error_arm_lines(
            &format!("output {index} "),
            &output.error_arms,
        )?);
    }

    Ok(lines)
}

fn processor_input_names(inputs: &ProcessorInputs) -> String {
    inputs
        .relays()
        .iter()
        .map(|name| name.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

pub(in crate::application) fn format_lookup_describe_output(
    name: impl Into<ModelName>,
    scheduled_node: &NodeSchedule,
    summary: &LookupDescribeEnvelope,
) -> String {
    let name = name.into();
    let mut lines = vec![
        format!("hash map: {}", name.as_str()),
        "kind: HASH MAP".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(Some(scheduled_node)));
    lines.extend([
        format!("key: {}", summary.key_field.as_str()),
        format!(
            "resource: {}@{}",
            summary.resource.as_str(),
            summary.resource_version
        ),
        format!("path: {}", summary.path),
        format!("codec: {}", summary.decode_using_codec.as_str()),
        format!("entries: {}", summary.entry_count),
    ]);
    append_entity_label_lines(&mut lines, scheduled_node.node.config.labels());
    lines.join("\n")
}

fn format_expression_list(expressions: &[nervix_models::Expression]) -> String {
    expressions
        .iter()
        .map(|expression| {
            expression_to_plexus(expression).unwrap_or_else(|error| format!("<invalid: {error}>"))
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The `persistent state:` and `replicated state:` lines a processor's `DESCRIBE` writes for
/// `state`, the state its branches keep: whether the owner saves it and its replicas copy it, as
/// the declaration of each kind's state says.
fn format_state_replication_lines(state: OwnershipStateComponent) -> [String; 2] {
    let replicated = state.replication().is_replicated();
    [
        format!("persistent state: {replicated}"),
        format!("replicated state: {replicated}"),
    ]
}

pub(in crate::application) fn format_deduplicator_describe_output(
    name: impl Into<ModelName>,
    deduplicator: &CreateDeduplicator,
    scheduled_node: Option<&NodeSchedule>,
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let key = deduplicator.deduplicate_on.to_canonical_plexus()?;
    let mut lines = vec![
        format!("deduplicator: {}", name.as_str()),
        "kind: DEDUPLICATOR".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(scheduled_node));
    lines.extend([
        format!("from: {}", processor_input_names(&deduplicator.from)),
        format!("mode: {}", deduplicator.mode.as_ref()),
        format!("deduplicate on: {key}"),
        format!("max time: {}", deduplicator.max_time),
        format!(
            "filter-where: {}",
            if deduplicator.filter_where.is_some() {
                "present"
            } else {
                "none"
            }
        ),
        "branch-local: true".to_string(),
    ]);
    lines.extend(format_state_replication_lines(
        OwnershipStateComponent::Deduplicator,
    ));
    lines.extend([
        "state structures: 1".to_string(),
        "structure 0:".to_string(),
        "  function: DEDUPLICATE_ON".to_string(),
        "  storage: recent_key_set".to_string(),
        format!("  key construction: {key}"),
        format!("  max time: {}", deduplicator.max_time),
    ]);
    lines.extend(format_error_arm_lines("", &deduplicator.error_arms)?);
    lines.extend(format_processor_output_lines(&deduplicator.output_routes)?);
    append_entity_label_lines(&mut lines, &deduplicator.labels);
    Ok(lines.join("\n"))
}

pub(in crate::application) fn format_junction_describe_output(
    name: impl Into<ModelName>,
    junction: &CreateJunction,
    scheduled_node: Option<&NodeSchedule>,
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let mut lines = vec![
        format!("junction: {}", name.as_str()),
        "kind: JUNCTION".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(scheduled_node));
    lines.extend([
        format!("from: {}", processor_input_names(&junction.from)),
        format!(
            "parametrized by: {}",
            format_node_parametrization(&junction.parametrized_by)
        ),
        format!("mode: {}", junction.mode.as_ref()),
        format!(
            "filter-where: {}",
            if junction.filter_where.is_some() {
                "present"
            } else {
                "none"
            }
        ),
        "branch-local: true".to_string(),
    ]);
    lines.extend(format_error_arm_lines("", &junction.error_arms)?);
    lines.extend(format_processor_output_lines(&junction.output_routes)?);
    append_entity_label_lines(&mut lines, &junction.labels);
    Ok(lines.join("\n"))
}

pub(in crate::application) fn format_reingestor_describe_output(
    name: impl Into<ModelName>,
    reingestor: &CreateReingestor,
    scheduled_node: Option<&NodeSchedule>,
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let mut lines = vec![
        format!("reingestor: {}", name.as_str()),
        "kind: REINGESTOR".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(scheduled_node));
    lines.extend([
        format!("from: {}", processor_input_names(&reingestor.from)),
        format!("mode: {}", reingestor.mode.as_ref()),
        format!(
            "filter-where: {}",
            if reingestor.filter_where.is_some() {
                "present"
            } else {
                "none"
            }
        ),
    ]);
    lines.extend(format_error_arm_lines("", &reingestor.error_arms)?);
    lines.extend(format_processor_output_lines(&reingestor.output_routes)?);
    append_entity_label_lines(&mut lines, &reingestor.labels);
    Ok(lines.join("\n"))
}

pub(in crate::application) fn format_correlator_describe_output(
    name: impl Into<ModelName>,
    correlator: &CreateCorrelator,
    scheduled_node: Option<&NodeSchedule>,
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let mut lines = vec![
        format!("correlator: {}", name.as_str()),
        "kind: CORRELATOR".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(scheduled_node));
    lines.extend([
        format!("left: {}", processor_input_names(&correlator.left)),
        format!("right: {}", processor_input_names(&correlator.right)),
        format!(
            "parametrized by: {}",
            format_node_parametrization(&correlator.parametrized_by)
        ),
        format!("mode: {}", correlator.mode.as_ref()),
        format!("match: {}", correlator.match_policy.as_ref()),
        format!(
            "correlate where: {}",
            expression_to_plexus(&correlator.correlate_where)
                .unwrap_or_else(|error| format!("<invalid: {error}>"))
        ),
        format!("max time: {}", correlator.max_time),
        format!(
            "filter-where: {}",
            if correlator.filter_where.is_some() {
                "present"
            } else {
                "none"
            }
        ),
        format!(
            "timeout left: {}",
            format_correlation_timeout_action(&correlator.timeout_policy.left)
        ),
        format!(
            "timeout right: {}",
            format_correlation_timeout_action(&correlator.timeout_policy.right)
        ),
        "branch-local: true".to_string(),
    ]);
    lines.extend(format_state_replication_lines(
        OwnershipStateComponent::CorrelatorRecords,
    ));
    lines.extend(format_error_arm_lines("", &correlator.error_arms)?);
    lines.extend(format_processor_output_lines(&correlator.output_routes)?);
    append_entity_label_lines(&mut lines, &correlator.labels);
    Ok(lines.join("\n"))
}

fn format_correlation_timeout_action(action: &nervix_models::CorrelationTimeoutAction) -> String {
    match action {
        nervix_models::CorrelationTimeoutAction::Drop => "DROP".to_string(),
        nervix_models::CorrelationTimeoutAction::SendTo { relay } => {
            format!("SEND TO {}", relay.as_str())
        }
    }
}

pub(in crate::application) fn format_reorderer_describe_output(
    name: impl Into<ModelName>,
    reorderer: &CreateReorderer,
    scheduled_node: Option<&NodeSchedule>,
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let mut lines = vec![
        format!("reorderer: {}", name.as_str()),
        "kind: REORDERER".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(scheduled_node));
    lines.extend([
        format!("from: {}", processor_input_names(&reorderer.from)),
        format!("mode: {}", reorderer.mode.as_ref()),
        format!("order by: {}", format_expression_list(&reorderer.order_by)),
        format!("max time: {}", reorderer.max_time),
        format!(
            "filter-where: {}",
            if reorderer.filter_where.is_some() {
                "present"
            } else {
                "none"
            }
        ),
        "branch-local: true".to_string(),
    ]);
    lines.extend(format_state_replication_lines(
        OwnershipStateComponent::ReordererRows,
    ));
    lines.extend(format_error_arm_lines("", &reorderer.error_arms)?);
    lines.extend(format_processor_output_lines(&reorderer.output_routes)?);
    append_entity_label_lines(&mut lines, &reorderer.labels);
    Ok(lines.join("\n"))
}

/// Whether an emitter instance's task runs on the node it is scheduled on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "lowercase")]
pub(in crate::application) enum EmitterInstanceStatus {
    /// Its task runs on its scheduled node.
    Running,
    /// It serves partitions, but its scheduled node runs no task for it.
    Stopped,
    /// It serves no input partition, so it runs nothing.
    Idle,
    /// Its scheduled node did not report whether its task runs.
    Unknown,
}

/// One instance of an emitter with several, as `DESCRIBE EMITTER` lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct EmitterInstanceSummary {
    pub(in crate::application) index: u64,
    pub(in crate::application) owner: Option<ClusterNodeName>,
    pub(in crate::application) status: EmitterInstanceStatus,
    /// The units of its input relays it serves, in partition order.
    pub(in crate::application) partitions: Vec<Unit>,
}

impl EmitterInstanceSummary {
    /// `instance <index>: node=<owner> status=<status> partitions=<list|all|none>`, where `all`
    /// names the one unit of inputs that are not divided into partitions.
    fn describe_line(&self) -> String {
        let owner = match &self.owner {
            Some(owner) => owner.as_str(),
            None => "-",
        };
        let mut partitions = Vec::with_capacity(self.partitions.len());
        for unit in &self.partitions {
            let label = match unit.kind() {
                UnitKind::Partition(partition) => partition.to_string(),
                UnitKind::Single => "all".to_string(),
                UnitKind::Instance(index) => format!("instance {index}"),
            };
            partitions.push(label);
        }
        let partitions = if partitions.is_empty() {
            "none".to_string()
        } else {
            partitions.join(",")
        };
        format!(
            "instance {}: node={owner} status={} partitions={partitions}",
            self.index, self.status
        )
    }
}

pub(in crate::application) fn format_emitter_describe_output(
    name: impl Into<ModelName>,
    emitter: &CreateEmitter,
    payload: &EmitterPayloadPresentation,
    scheduled_node: Option<&NodeSchedule>,
    status: Option<&DataflowNodeStatusEnvelope>,
    instances: &[EmitterInstanceSummary],
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let mut lines = vec![
        format!("emitter: {}", name.as_str()),
        "kind: EMITTER".to_string(),
    ];
    lines.extend(
        emitter
            .connector
            .entity_presentation()?
            .with_envelope(&emitter.envelope)?
            .describe_lines()?,
    );
    lines.push(match &emitter.batch {
        Some(batch) => format!("batch: {batch}"),
        None => "batch: none".to_owned(),
    });
    lines.push(format!("batch container: {payload}"));
    if matches!(
        emitter.connector.as_ref(),
        nervix_models::EmitterEntity::Iceberg(_)
    ) && emitter.batch.is_none()
    {
        lines.push(format!(
            "data file target: {}MiB",
            IcebergTableEmitter::DEFAULT_DATA_FILE_TARGET_BYTES / (1024 * 1024)
        ));
    }
    lines.push(format!(
        "flush: {}",
        emitter.flush_policy.to_canonical_plexus()
    ));
    lines.extend(format_error_arm_lines("", &emitter.error_arms)?);
    lines.extend([
        format!(
            "from: {}",
            emitter
                .from
                .relays()
                .iter()
                .map(|name| name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        format!(
            "codec: {}",
            match emitter.body.codec() {
                Some(name) => name.as_str(),
                None => "none",
            }
        ),
        format!(
            "body: {}",
            match &emitter.body {
                EmitterBody::Codec { .. } => "codec",
                EmitterBody::WithoutBody => "without body",
                EmitterBody::Values => "values",
                EmitterBody::Client => "native Arrow",
            }
        ),
        format!(
            "filter-map: {}",
            if !emitter.construction.is_empty() {
                "present"
            } else {
                "none"
            }
        ),
        format!(
            "headers: {}",
            format_header_model(emitter.connector.capabilities().headers)
        ),
    ]);
    if instances.is_empty() {
        lines.extend(format_schedule_placement_lines(scheduled_node));
    } else {
        lines.push(format!("instances: {}", emitter.instances));
        for instance in instances {
            lines.push(instance.describe_line());
        }
    }
    if let Some(status) = status {
        // A destination refusing writes as it is configured is retried like an outage, but an
        // operator repairs it, so it reads as a misconfiguration rather than a transient error.
        let (transient_error, misconfiguration) = if status.misconfigured {
            (None, status.transient_error.as_deref())
        } else {
            (status.transient_error.as_deref(), None)
        };
        lines.extend([
            format!("status: {}", status.status),
            // What the node is doing when it is neither working nor broken, such as waiting for a
            // connection from a shared client's pool.
            format!("detail: {}", status.detail.as_deref().unwrap_or("-")),
            format!("transient error: {}", transient_error.unwrap_or("-")),
            format!(
                "reconnect backoff: {}",
                status.reconnect_backoff.as_deref().unwrap_or("-")
            ),
            format!(
                "reconnect wait: {}",
                match status.reconnect_wait_millis {
                    Some(millis) => format!("{millis}ms"),
                    None => "-".to_string(),
                }
            ),
            // The wait the outside system asked for, which the retry honours up to its MAX.
            format!(
                "server back-off: {}",
                status.server_backoff.as_deref().unwrap_or("-")
            ),
            // A refusal of the configured writes and the give-up clock follow the retry delay.
            format!("misconfigured: {}", misconfiguration.unwrap_or("-")),
            format!(
                "give up in: {}",
                match status.give_up_wait_millis {
                    Some(millis) => format!("{millis}ms"),
                    None => "-".to_string(),
                }
            ),
        ]);
    }
    append_entity_label_lines(&mut lines, &emitter.labels);
    Ok(lines.join("\n"))
}

pub(in crate::application) fn format_window_processor_describe_output(
    name: impl Into<ModelName>,
    processor: &CreateWindowProcessor,
    aggregate: &WindowAggregateProgram,
    scheduled_node: Option<&NodeSchedule>,
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let mut lines = vec![
        format!("window processor: {}", name.as_str()),
        "kind: WINDOW PROCESSOR".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(scheduled_node));
    lines.extend([
        format!("from: {}", processor_input_names(&processor.from)),
        format!("mode: {:?}", processor.mode),
        format!("width: {}", processor.width.to_describe_string()),
        format!("step: {}", processor.step.to_describe_string()),
        format!(
            "filter-where: {}",
            if processor.filter_where.is_some() {
                "present"
            } else {
                "none"
            }
        ),
        "branch-local: true".to_string(),
        format!("aggregate structures: {}", aggregate.demands().len()),
    ]);
    lines.extend(format_error_arm_lines("", &processor.error_arms)?);
    lines.extend(format_processor_output_lines(&processor.output_routes)?);
    let references = aggregate.demand_reference_counts();
    let chosen = ChosenFunctionNames::of(&aggregate.invocations());
    for demand in aggregate.demands() {
        lines.extend(format_window_aggregate_demand(demand, &references, &chosen));
    }
    append_entity_label_lines(&mut lines, &processor.labels);
    Ok(lines.join("\n"))
}

pub(in crate::application) fn format_wasm_processor_describe_output(
    name: impl Into<ModelName>,
    processor: &nervix_models::CreateWasmProcessor,
    scheduled_node: Option<&NodeSchedule>,
    summaries: &[(Unit, WasmUnitStateInspection)],
    guests: &[nervix_models::WasmUnitGuests],
) -> error_stack::Result<String, CanonicalPlexusError> {
    let name = name.into();
    let mut lines = vec![
        format!("wasm processor: {}", name.as_str()),
        "kind: WASM PROCESSOR".to_string(),
    ];
    lines.extend(format_schedule_placement_lines(scheduled_node));
    lines.extend([
        format!("from: {}", processor_input_names(&processor.from)),
        format!("mode: {}", processor.mode.as_ref()),
        format!("resource: {}", processor.resource.as_str()),
        format!("resource version: {}", processor.resource_version),
        format!("file: {}", processor.file),
        format!("max fuel: {}", processor.limits.max_fuel),
        format!("max memory: {} bytes", processor.limits.max_memory_bytes),
        format!(
            "max table elements: {}",
            processor.limits.max_table_elements
        ),
        format!(
            "rejected state policy: {}",
            processor.rejected_state_policy.as_ref()
        ),
        format!("ABI serialization: {}", nervix_wasm::ABI_SERIALIZATION_NAME),
        format!(
            "filter-where: {}",
            if processor.filter_where.is_some() {
                "present"
            } else {
                "none"
            }
        ),
        "flush: guest-controlled".to_string(),
        "branch-local: true".to_string(),
    ]);
    lines.extend(format_state_replication_lines(
        OwnershipStateComponent::WasmProcessor,
    ));
    lines.extend(format_error_arm_lines("", &processor.error_arms)?);
    lines.extend(format_processor_output_lines(&processor.output_routes)?);
    // What the live guests of each unit hold on its owner, by unit.
    let mut held = std::collections::BTreeMap::new();
    for unit_guests in guests {
        held.insert(unit_guests.unit, unit_guests);
    }
    // The summary of each unit's lifetimes and counts; `SHOW WASM PROCESSOR ... STATE` pages the
    // branch entries behind them.
    for (unit, summary) in summaries {
        if let nervix_models::UnitKind::Partition(partition) = unit.kind() {
            lines.push(format!("state partition: {partition}"));
        }
        lines.extend(nervix_client_wire::wasm_unit_summary_lines(summary));
        // A unit whose owner reported no guests holds none.
        let (count, bytes) = match held.get(unit) {
            Some(unit_guests) => (unit_guests.guests, unit_guests.bytes),
            None => (0, 0),
        };
        lines.push(format!("guests: {count}"));
        lines.push(format!("guest bytes: {bytes}"));
    }
    append_entity_label_lines(&mut lines, &processor.labels);
    Ok(lines.join("\n"))
}

/// The text `DESCRIBE RESOURCE <name>` prints for `description`.
pub(in crate::application) fn format_resource_description(
    description: &ResourceDescription,
) -> String {
    let latest = match description.latest_version {
        Some(version) => version.to_string(),
        None => "(none)".to_string(),
    };
    let version_numbers = if description.versions.is_empty() {
        "(none)".to_string()
    } else {
        description
            .versions
            .iter()
            .map(|version| version.version.to_string())
            .collect::<Vec<_>>()
            .join(",")
    };
    let mut lines = vec![
        format!("resource: {}", description.resource.as_str()),
        format!("latest: {latest}"),
        format!("versions: {version_numbers}"),
        "version_details:".to_string(),
    ];
    if description.versions.is_empty() {
        lines.push("- none".to_string());
    }
    for version in &description.versions {
        lines.push(format!(
            "- version={} root_checksum={} manifest_checksum={} file_count={} total_bytes={} \
             created_by_node={} created_at={}",
            version.version,
            version.root_checksum,
            version.manifest_checksum,
            version.file_count,
            version.total_bytes,
            version.created_by_node,
            version.created_at
        ));
        lines.push("  entries:".to_string());
        lines.extend(format_resource_entry_lines(&version.entries));
    }
    lines.extend(format_resource_usage_lines(&description.usages));
    lines.join("\n")
}

/// The lines listing the entries of one resource version.
pub(in crate::application) fn format_resource_entry_lines(
    entries: &ResourceVersionEntries,
) -> Vec<String> {
    match entries {
        ResourceVersionEntries::Listed(entries) if entries.is_empty() => {
            vec!["  - none".to_string()]
        }
        ResourceVersionEntries::Listed(entries) => {
            entries.iter().map(format_resource_manifest_entry).collect()
        }
        ResourceVersionEntries::Unavailable { reason } => {
            vec![format!("  - unavailable error={reason}")]
        }
    }
}

fn format_resource_manifest_entry(entry: &ResourceManifestEntry) -> String {
    let (entry_type, size, checksum) = match &entry.content {
        ResourceEntryContent::File { size, checksum } => ("file", *size, checksum.as_str()),
        ResourceEntryContent::Directory => ("directory", 0, "-"),
    };
    format!(
        "  - type={} path={} size={} checksum={}",
        entry_type, entry.path, size, checksum
    )
}

/// The `usages` lines: one per model bound to a version of a resource.
pub(in crate::application) fn format_resource_usage_lines(usages: &[ResourceUsage]) -> Vec<String> {
    let mut lines = vec!["usages:".to_string()];
    if usages.is_empty() {
        lines.push("- none".to_string());
    }
    for usage in usages {
        let kind = match usage.node.kind {
            ModelKind::Lookup => "hash_map",
            kind => kind.as_str(),
        };
        lines.push(format!(
            "- kind={kind} name={} version={}",
            usage.node.identifier.as_str(),
            usage.version
        ));
    }
    lines
}

fn format_window_aggregate_demand(
    demand: &WindowAggregateDemand,
    references: &[usize],
    chosen: &ChosenFunctionNames,
) -> Vec<String> {
    let mut lines = vec![
        format!("structure {}:", demand.id),
        format!("  functions: {}", chosen.functions(demand).join(", ")),
        format!("  storage: {}", demand.storage.plexus_name()),
        format!(
            "  references: {}",
            references.get(demand.id).copied().unwrap_or(0)
        ),
    ];
    match &demand.arguments {
        WindowArguments::Single(input) => {
            lines.push(format!("  input: {}", format_window_aggregate_input(input)));
        }
        WindowArguments::Pair { first, second } => {
            lines.push(format!(
                "  inputs: {}, {}",
                format_window_aggregate_input(first),
                format_window_aggregate_input(second)
            ));
        }
    }
    if let Some(config) = &demand.linear_histogram {
        lines.push(format!("  buckets: {}", config.buckets));
        lines.push(format!("  min: {}", format_f64_for_describe(config.min)));
        lines.push(format!("  max: {}", format_f64_for_describe(config.max)));
        lines.push(format!(
            "  delay: {}",
            humantime::format_duration(config.delay)
        ));
    }
    lines
}

/// The written names of a window's `SUM` and `AVG` calls with the result type each settled on,
/// such as `SUM::<I64>`, by the structure that answers them and then by function.
struct ChosenFunctionNames {
    by_structure: BTreeMap<usize, BTreeMap<WindowAggregateFunction, BTreeSet<String>>>,
}

impl ChosenFunctionNames {
    fn of(invocations: &[&WindowAggregateInvocation]) -> Self {
        let mut by_structure: BTreeMap<_, BTreeMap<_, BTreeSet<_>>> = BTreeMap::new();
        for invocation in invocations {
            if invocation.result_type.is_none() {
                continue;
            }
            by_structure
                .entry(invocation.demand_id)
                .or_default()
                .entry(invocation.function)
                .or_default()
                .insert(invocation.plexus_name());
        }
        Self { by_structure }
    }

    /// The functions a structure serves, in its order: each `SUM` and `AVG` once for every result
    /// type its calls settled on, in name order, such as `SUM::<I64>, SUM::<U16>`, and every other
    /// function by name.
    fn functions(&self, demand: &WindowAggregateDemand) -> Vec<String> {
        let by_function = self.by_structure.get(&demand.id);
        let mut functions = Vec::with_capacity(demand.functions.len());
        for function in demand.functions.iter() {
            let names = match by_function {
                Some(by_function) => by_function.get(function),
                None => None,
            };
            match names {
                Some(names) => functions.extend(names.iter().cloned()),
                None => functions.push(function.plexus_name().to_string()),
            }
        }
        functions
    }
}

fn format_window_aggregate_input(expr: &nervix_vm::program::Expr) -> String {
    match expr {
        nervix_vm::program::Expr::FieldRef(field_ref) => {
            format!("{}.{}", field_ref.relay, field_ref.field)
        }
        _ => format!("{expr:?}"),
    }
}

fn format_f64_for_describe(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.1}")
    } else {
        value.to_string()
    }
}

pub(in crate::application) fn format_placement_runtime_nodes(nodes: &[NodeRef]) -> String {
    format_placement_runtime_nodes_in_context(nodes, nodes)
}

pub(in crate::application) fn format_placement_unit_nodes(units: &[NodeUnitRef]) -> String {
    let context = units
        .iter()
        .map(|member| member.node.clone())
        .collect::<Vec<_>>();
    units
        .iter()
        .map(|member| {
            format!(
                "{}{}",
                format_placement_runtime_node(&member.node, &context),
                member.unit.label_suffix()
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(in crate::application) fn format_placement_runtime_nodes_in_context(
    nodes: &[NodeRef],
    context: &[NodeRef],
) -> String {
    nodes
        .iter()
        .map(|node| format_placement_runtime_node(node, context))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(in crate::application) fn format_placement_runtime_node(
    node: &NodeRef,
    context: &[NodeRef],
) -> String {
    let kind_collision = context
        .iter()
        .any(|candidate| candidate.identifier == node.identifier && candidate.kind != node.kind);
    if kind_collision {
        format!("{}:{}", node.kind.as_ref(), node.identifier.as_str())
    } else {
        node.identifier.to_string()
    }
}

pub(in crate::application) fn placement_rule_runtime_nodes(
    rule: &PlacementRulePlan,
) -> Vec<NodeRef> {
    let mut nodes = Vec::new();
    for endpoint in &rule.endpoint_pairs {
        for node in std::iter::once(&endpoint.source)
            .chain(std::iter::once(&endpoint.destination))
            .chain(endpoint.corridor.iter())
        {
            if !nodes.contains(node) {
                nodes.push(node.clone());
            }
        }
    }
    for claim in &rule.claims {
        for node in [&claim.left, &claim.right] {
            if !nodes.contains(node) {
                nodes.push(node.clone());
            }
        }
    }
    nodes
}

pub(in crate::application) fn placement_rule_endpoint_nodes(
    rule: &PlacementRulePlan,
    sources: bool,
) -> Vec<NodeRef> {
    let mut nodes = Vec::new();
    for endpoint in &rule.endpoint_pairs {
        let node = if sources {
            &endpoint.source
        } else {
            &endpoint.destination
        };
        if !nodes.contains(node) {
            nodes.push(node.clone());
        }
    }
    nodes
}

pub(in crate::application) fn placement_rule_scope(rule: &PlacementRulePlan) -> &'static str {
    match rule.scope {
        nervix_models::PlacementScope::DomainWide => "domain-wide",
        nervix_models::PlacementScope::Corridor { .. } => "corridor",
    }
}

pub(in crate::application) fn placement_rule_coverage_status(
    rule: &PlacementRulePlan,
) -> &'static str {
    let connected_pairs = rule
        .endpoint_pairs
        .iter()
        .filter(|pair| pair.connected)
        .count();
    if connected_pairs == 0
        && (rule.scope != nervix_models::PlacementScope::DomainWide || rule.claims.is_empty())
    {
        return "empty";
    }

    let effective_claims = rule.claims.iter().filter(|claim| claim.effective).count();
    if !rule.claims.is_empty() && effective_claims == 0 {
        return "overridden";
    }
    if connected_pairs == rule.endpoint_pairs.len() && effective_claims == rule.claims.len() {
        "effective"
    } else {
        "partial"
    }
}

/// The placement members whose names start with `prefix`, as the placement owner offers them to
/// the console's member choices: eligible runtime nodes with unambiguous names.
pub(in crate::application) fn placement_runtime_node_ref_suggestions<'a>(
    models: impl IntoIterator<Item = &'a Model<RequestedResourceVersion>>,
    prefix: &str,
) -> Vec<String> {
    let prefix = prefix.to_ascii_lowercase();
    let mut suggestions = Vec::new();
    for member in placement_members(models) {
        if member.identifier.as_str().starts_with(&prefix) {
            suggestions.push(member.identifier.to_string());
        }
    }
    suggestions
}

pub(in crate::application) fn ordered_placement_corridor(
    endpoint: &PlacementEndpointPairPlan,
) -> Vec<NodeRef> {
    let longest_witness = endpoint
        .witnesses
        .iter()
        .max_by_key(|witness| witness.path.len());
    let mut ordered = if let Some(witness) = longest_witness {
        witness.path.clone()
    } else if endpoint.source == endpoint.destination {
        vec![endpoint.source.clone()]
    } else {
        vec![endpoint.source.clone(), endpoint.destination.clone()]
    };
    let mut seen = HashSet::default();
    let mut unique = Vec::with_capacity(endpoint.corridor.len());
    for node in ordered.drain(..).chain(endpoint.corridor.iter().cloned()) {
        if seen.insert(node.clone()) {
            unique.push(node);
        }
    }
    unique
}

pub(in crate::application) fn placement_claim_owner(rules: &[PlacementName]) -> String {
    if rules.is_empty() {
        "unconstrained".to_string()
    } else {
        rules
            .iter()
            .map(|rule| rule.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

pub(in crate::application) fn placement_groups_claimed_by_rule<'a>(
    plan: &'a PlacementPlan,
    rule: &PlacementRulePlan,
) -> Vec<&'a PlacementRequireGroupPlan> {
    let require_claims = rule
        .claims
        .iter()
        .filter(|claim| {
            claim.effective && claim.effective_policy == PlacementPolicy::RequireColocation
        })
        .collect::<Vec<_>>();
    plan.require_groups
        .iter()
        .filter(|group| {
            require_claims.iter().any(|claim| {
                group.members.iter().any(|member| member.node == claim.left)
                    && group
                        .members
                        .iter()
                        .any(|member| member.node == claim.right)
            })
        })
        .collect()
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "loom", feature = "deloxide"))
))]
#[path = "describe_output_properties.rs"]
mod properties;

#[cfg(test)]
mod tests {
    use meticulous::OptionExt as _;
    use nervix_models::ClusterNodeName;

    use super::{super::test_fixtures::placement_member, *};

    #[test]
    fn an_emitter_instance_line_names_its_owner_status_and_the_partitions_it_serves() {
        let node = ClusterNodeName::parse("node-2").assured("a literal node name");
        let running = EmitterInstanceSummary {
            index: 1,
            owner: Some(node.clone()),
            status: EmitterInstanceStatus::Running,
            partitions: vec![Unit::partition(1), Unit::partition(3)],
        };
        assert_eq!(
            running.describe_line(),
            "instance 1: node=node-2 status=running partitions=1,3"
        );
        let whole = EmitterInstanceSummary {
            index: 0,
            owner: Some(node),
            status: EmitterInstanceStatus::Unknown,
            partitions: vec![Unit::SINGLE],
        };
        assert_eq!(
            whole.describe_line(),
            "instance 0: node=node-2 status=unknown partitions=all"
        );
        let idle = EmitterInstanceSummary {
            index: 5,
            owner: None,
            status: EmitterInstanceStatus::Idle,
            partitions: Vec::new(),
        };
        assert_eq!(
            idle.describe_line(),
            "instance 5: node=- status=idle partitions=none"
        );
        assert_eq!(EmitterInstanceStatus::Stopped.to_string(), "stopped");
    }

    /// A reorderer's held rows and a correlator's held records live only in their running branch
    /// tasks, so their descriptions say that no snapshot persists them and no replica copies them.
    #[test]
    fn a_reorderer_and_a_correlator_describe_what_they_hold_as_neither_persisted_nor_replicated() {
        let entropy = [0_u8; 256];
        let mut arbitrary =
            nervix_arbitrary::Arbitrary::new(&entropy, nervix_arbitrary::Domain::Plexus);
        let name = ModelName::parse("held").assured("a literal model name");
        let reorderer =
            format_reorderer_describe_output(name.clone(), &arbitrary.create_reorderer(), None);
        let correlator =
            format_correlator_describe_output(name, &arbitrary.create_correlator(), None);
        for description in [reorderer, correlator] {
            let description = description.assured("a generated model renders as canonical Plexus");
            assert!(
                description.contains(
                    "branch-local: true\npersistent state: false\nreplicated state: false\n"
                ),
                "{description}"
            );
        }
    }

    #[test]
    fn a_resource_description_renders_every_version_entry_and_usage() {
        let version = |number: u64, entries: ResourceVersionEntries| {
            nervix_models::ResourceVersionDescription {
                version: std::num::NonZeroU64::new(number).assured("the test version is non-zero"),
                root_checksum: format!("root{number}"),
                manifest_checksum: format!("manifest{number}"),
                file_count: 1,
                total_bytes: 5,
                created_at: nervix_models::Timestamp::from_unix_nanos(0),
                created_by_node: ClusterNodeName::parse("node-1").assured("a literal node name"),
                entries,
            }
        };
        let usage = |kind: ModelKind, name: &str, number: u64| ResourceUsage {
            node: NodeRef::new(kind, ModelName::parse(name).assured("a literal model name")),
            version: std::num::NonZeroU64::new(number).assured("the test version is non-zero"),
        };
        let description = ResourceDescription {
            resource: nervix_models::ResourceName::parse("bundle").assured("a literal resource"),
            latest_version: std::num::NonZeroU64::new(1),
            versions: vec![
                version(
                    1,
                    ResourceVersionEntries::Listed(vec![
                        ResourceManifestEntry {
                            path: "release notes.txt".to_string(),
                            content: ResourceEntryContent::File {
                                size: 5,
                                checksum: "abc".to_string(),
                            },
                        },
                        ResourceManifestEntry {
                            path: "guides".to_string(),
                            content: ResourceEntryContent::Directory,
                        },
                    ]),
                ),
                version(2, ResourceVersionEntries::Listed(Vec::new())),
                version(
                    3,
                    ResourceVersionEntries::Unavailable {
                        reason: "manifest missing".to_string(),
                    },
                ),
            ],
            usages: vec![
                usage(ModelKind::Client, "store", 1),
                usage(ModelKind::Lookup, "by_id", 1),
            ],
        };

        assert_eq!(
            format_resource_description(&description),
            [
                "resource: bundle",
                "latest: 1",
                "versions: 1,2,3",
                "version_details:",
                "- version=1 root_checksum=root1 manifest_checksum=manifest1 file_count=1 \
                 total_bytes=5 created_by_node=node-1 created_at=1970-01-01 00:00:00 UTC",
                "  entries:",
                "  - type=file path=release notes.txt size=5 checksum=abc",
                "  - type=directory path=guides size=0 checksum=-",
                "- version=2 root_checksum=root2 manifest_checksum=manifest2 file_count=1 \
                 total_bytes=5 created_by_node=node-1 created_at=1970-01-01 00:00:00 UTC",
                "  entries:",
                "  - none",
                "- version=3 root_checksum=root3 manifest_checksum=manifest3 file_count=1 \
                 total_bytes=5 created_by_node=node-1 created_at=1970-01-01 00:00:00 UTC",
                "  entries:",
                "  - unavailable error=manifest missing",
                "usages:",
                "- kind=client name=store version=1",
                "- kind=hash_map name=by_id version=1",
            ]
            .join("\n")
        );

        let empty = ResourceDescription {
            latest_version: None,
            versions: Vec::new(),
            usages: Vec::new(),
            ..description
        };
        assert_eq!(
            format_resource_description(&empty),
            "resource: bundle\nlatest: (none)\nversions: (none)\nversion_details:\n- \
             none\nusages:\n- none"
        );
    }

    #[test]
    fn placement_runtime_node_rendering_qualifies_only_kind_collisions() {
        let nodes = vec![
            placement_member("shared", ModelKind::Junction),
            placement_member("shared", ModelKind::Deduplicator),
            placement_member("emitter", ModelKind::Emitter),
        ];

        assert_eq!(
            format_placement_runtime_nodes(&nodes),
            "junction:shared, deduplicator:shared, emitter"
        );
        assert_eq!(
            format_placement_runtime_nodes(&[
                placement_member("source", ModelKind::Junction),
                placement_member("emitter", ModelKind::Emitter),
            ]),
            "source, emitter"
        );
    }

    #[test]
    fn a_prometheus_ingestor_describes_the_response_bound_in_effect() {
        use nervix_models::{IngestQuiesceMode, PrometheusIngestMode, PrometheusQueryIngestor};

        use super::super::test_fixtures::{named, scheduled_node};

        let summary = RuntimeIngestorDescribe {
            source_metrics: Vec::new(),
            running: true,
            ready: true,
            quiesce_state: None,
            quiesce_counters: Default::default(),
            transport_redeliveries_total: 0,
            decode_rejections_total: 0,
            last_decode_rejection: None,
            oversized_payloads_total: 0,
            memory_backpressure_paused: false,
            connection_error: None,
            misconfigured: false,
            reconnect_backoff: None,
            reconnect_wait_millis: None,
            server_backoff: None,
            kafka_domain_offsets: None,
            client_producers: None,
            rate_limit: None,
        };
        let written = "1KiB"
            .parse()
            .assured("the fixture size is a whole number of kibibytes");
        for (max_body_size, line) in [
            (None, "options: QUERY 'up' MAX BODY SIZE 16MiB EVERY 15s"),
            (
                Some(written),
                "options: QUERY 'up' MAX BODY SIZE 1KiB EVERY 15s",
            ),
        ] {
            let mut scheduled = scheduled_node("samples", ModelKind::Ingestor);
            let Model::Ingestor(ingestor) = scheduled.node.config.as_mut() else {
                panic!("the fixture constructs an ingestor");
            };
            let IngestorInput::Transport(input) = &mut ingestor.input else {
                panic!("the fixture constructs a transport ingestor");
            };
            input.source = PrometheusQueryIngestor {
                client: named("prom_main"),
                query: "up".to_owned(),
                max_body_size,
                every: "15s"
                    .parse()
                    .assured("the fixture cadence is a positive duration"),
                mode: PrometheusIngestMode::NoAck,
                quiesce: IngestQuiesceMode::Suspend,
            }
            .into();
            let Model::Ingestor(ingestor) = scheduled.node.config.as_ref() else {
                panic!("the fixture constructs an ingestor");
            };

            let described = format_ingestor_describe_output(
                &ingestor.name,
                ingestor,
                &scheduled,
                Unit::SINGLE,
                &summary,
                None,
            )
            .assured("the current ingestor configuration renders");

            assert!(
                described.lines().any(|candidate| candidate == line),
                "expected `{line}` in {described}"
            );
        }
    }

    #[test]
    fn placement_completion_respects_every_node_ingestor_declarations() {
        use nervix_models::{
            EndpointIngestMode, HttpEndpointIngestor, IngestQuiesceMode, IngestorEntity,
            SyslogIngestMode, SyslogListenerIngestor, WebsocketsEndpointIngestor,
        };

        use super::super::test_fixtures::{named, scheduled_node};

        let scheduled = scheduled_node("intake", ModelKind::Ingestor);
        assert_eq!(
            placement_members(std::slice::from_ref(scheduled.node.config.as_ref())),
            vec![placement_member("intake", ModelKind::Ingestor)]
        );

        let sources: [IngestorEntity; 3] = [
            HttpEndpointIngestor {
                endpoint: named("http_intake"),
                mode: EndpointIngestMode::NoAck,
                quiesce: IngestQuiesceMode::Reject {
                    retry_after: "1s".to_owned(),
                },
            }
            .into(),
            WebsocketsEndpointIngestor {
                endpoint: named("websocket_intake"),
                mode: EndpointIngestMode::NoAck,
                quiesce: IngestQuiesceMode::EndpointBuffer {
                    max_size: "1MiB".to_owned(),
                    response: nervix_models::EndpointPauseResponse::Immediate,
                },
            }
            .into(),
            SyslogListenerIngestor {
                client: named("syslog_listener"),
                mode: SyslogIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Suspend,
            }
            .into(),
        ];
        for source in sources {
            let mut model = scheduled.node.config.clone();
            let Model::Ingestor(ingestor) = model.as_mut() else {
                panic!("the fixture constructs an ingestor");
            };
            let IngestorInput::Transport(input) = &mut ingestor.input else {
                panic!("the fixture constructs a transport ingestor");
            };
            input.source = source;
            assert!(model.executes_on_every_cluster_node());
            assert!(placement_members(std::slice::from_ref(model.as_ref())).is_empty());
        }
    }
}
