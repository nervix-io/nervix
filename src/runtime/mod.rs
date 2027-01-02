//! What one node executes.
//!
//! Layer: data plane.
//!
//! - **Owns.** Relay boundaries and their fan-out, branch-local processor tasks, the host that
//!   drives ingestor and emitter connectors, compiled programs, materialized state, deduplication,
//!   reordering, windows, correlation, generators, in-flight acknowledgement tracking, node-owned
//!   state persistence and replication, and the entities that bind listening ports.
//! - **Depends on.** The engines — the VM, the UDF and WASM hosts, codecs, the connector crates,
//!   the interconnect, the state and resource stores — vocabulary and typed execution plans.
//! - **Must not know.** Plexus text, transactions, the gRPC surface or consensus. It is told what to
//!   run and runs it.
//!
//! Schedule application, processor tasks, entrypoints, emitters and message-error delivery consume
//! complete typed revisions and prepared plans. This module also holds connector host composition.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::{NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    time::Duration,
};

use ahash::{HashMap, HashMapExt, HashSet, RandomState};
use arch_into::ArchInto as _;
use arrow_array::{
    Array, ArrayRef, BooleanArray, ListArray, RecordBatch, RecordBatchOptions, StringArray,
    UInt64Array,
    builder::{
        ArrayBuilder, BooleanBuilder, DurationNanosecondBuilder, FixedSizeListBuilder,
        Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder,
        ListBuilder, StringBuilder, TimestampNanosecondBuilder, UInt8Builder, UInt16Builder,
        UInt32Builder, UInt64Builder, make_builder,
    },
    new_empty_array, new_null_array,
};
use arrow_schema::DataType as ArrowDataType;
use arrow_select::{
    concat::concat as concat_arrow_arrays, filter::filter as filter_arrow_array,
    take::take as take_arrow_array,
};
#[cfg(test)]
use chrono::TimeZone as _;
use error_stack::Report;
use fjall::Database;
use futures_util::{future::BoxFuture, stream::FuturesUnordered};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::{ApproxInto as _, CheckedApproxInto as _};
use nervix_branches::{BranchRegistry, BranchSnapshotEntry};
use nervix_checkpoint_replication::{
    Announcer, AnnouncerStep, CheckpointReplication, ReadinessSwitch,
};
use nervix_dns::DnsResolver;
use nervix_execution::Executor;
use nervix_interconnect::{
    EntityGatePurpose, Envelope, InterconnectRequest, RelayAdmission, RelayAdmissionStatus,
    RelayCancellationGuard, RelayDelivery, RelayMessagePosition, RelayMessageSpan, RelayPayload,
    RelayPayloadBranch, RelayPayloadKind, RelayPayloadRoute, RelayRowsOrigin, Transport,
    WasmStateResetTarget,
};
use nervix_models::{
    AckMode, BranchKeyFingerprint, CheckpointLineage, ClientConfigEntry, ClientName,
    ClientProducerEndReason, ClientResourceMount, ClusterNodeIdentity, ClusterNodeIncarnation,
    ClusterNodeName, CodecName, CommandExecutionReference, CoordinationIdentity,
    CorrelationTimeoutAction, CorrelatorMatchPolicy, DomainClockAuthority, DomainConfig,
    DomainName, DomainNodeRef, DomainNodeUnitRef, DomainState, EmitterName, EndpointName,
    EndpointType, EntityGateTargets, ErrorArmPosition, ErrorClassSelector, FieldName, FieldPath,
    FlushPolicy, GateOperation, GeneratorName, InferencerTensorDeclaration, IngestQuiesceMode,
    IngestQuiesceOverflow, IngestTimestampSource, IngestorName, Literal as ModelLiteral,
    LookupName, MaterializedStatePolicy, MessageErrorClass, MessageErrorOperation, ModelKind,
    ModelName, MoveId, MovePhase, MoveStep, NodeRef, NodeUnitRef, OwnershipStateComponent,
    OwnershipStateRecoveryOutcome, OwnershipStateReset, OwnershipStateResetCause, ParametrizerName,
    ParseAsType, PartitionSeed, RaisedMessageError, RecordedMoves, RejectedErrorClass, RelayName,
    RemoteAckOutcome, RemoteAckRegistration, RemoteAckResolution, RemoteRuntimeField,
    ReportedError, ResolvedParametrization, ResolvedParametrizerPartitions, ResourceId,
    ResourceName, RouteConstruction, SchemaFingerprint, SignalingProtocolName, SignalingWireFormat,
    StructuredMessageError, SubscriptionName, Timestamp, Unit, WasmCheckpointInspection,
    WasmRejectedStatePolicy, WasmSavedStateRejection, WasmStateGeneration, WasmStateResetScope,
    message_error_scope,
};
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "runtime tests construct configuration before planning"
    )
)]
mod fixture_vocabulary {
    pub(super) use nervix_models::{
        ClusterSchedule, CreateClientHttp, CreateClientPrometheus, CreateClientRabbitMq,
        CreateEmitter, CreateIngestor, CreateReingestor, CreateRelay, IngestorEntity, Model,
        NodeSchedule, RouteParametrization, ScheduledDomain,
    };
}
#[cfg(test)]
use fixture_vocabulary::*;
use nervix_primitives::{
    collections::DashMap,
    publication::{ArcSwap, ArcSwapOption, Cache},
    stream::StreamExt,
    sync::{
        Arc, CancellationToken, Mutex, Notify, StdArc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        broadcast, mpsc, oneshot, watch,
    },
    task::{AbortOnDropHandle, JoinHandle, TaskTracker},
    time::{Instant, sleep, sleep_until, timeout_at},
};
use nervix_recovery::{Discarded as _, NoReceiver as _};
use nervix_revision_installation::RevisionInstallation;
use nervix_roto::{UdfExecutor, UdfProgram};
#[cfg(test)]
use nervix_vm::VmInlineRowLimit;
use nervix_vm::{
    CompileBinding as VmCompileBinding, CompileNamespace as VmCompileNamespace,
    CompileOptions as VmCompileOptions, CompiledPredicate as VmCompiledPredicate,
    CompiledProgram as VmCompiledProgram, ExecutionContext as VmExecutionContext,
    FunctionInjector as VmFunctionInjector, OutputMode as VmOutputMode,
    PredicateCompileOptions as VmPredicateCompileOptions, SchemaSensitivity as VmSchemaSensitivity,
    SemanticScopePolicy, TypedArray as VmTypedArray, TypedBatch as VmTypedBatch,
    UdfSignatures as VmUdfSignatures,
    compile_predicate_with_options_for_bindings as compile_vm_predicate_with_options_for_bindings,
    compile_program_with_options_for_bindings_with_sensitivity as compile_vm_program_with_options_for_bindings_with_sensitivity,
    execute_predicate_in_context as execute_vm_predicate_in_context,
    execute_program_with_selection_in_context,
    infer_set_expr_types_for_bindings_with_udfs as infer_vm_set_expr_types_for_bindings_with_udfs,
    lower_finalized_output_filter, lower_generated_route, lower_route_construction,
    lower_transforming_route,
    program::{
        CaseArm, Expr, FunctionName, InternalFieldNamespace, InternalFieldRef, Literal,
        Span as VmSpan, SpannedExpr,
    },
    window::{
        CompiledWindowDemand, CompiledWindowExpr, CompiledWindowRoute, WINDOW_ARGUMENT_NAMESPACE,
        WindowAggregateFunction, WindowAggregateInvocation, WindowAggregateProgram,
        WindowAggregateStorageKind, WindowArgumentColumn, WindowArguments,
        WindowLinearHistogramConfig, WindowPaneLayout, WindowSketchConfig,
        lower_window_assignments,
    },
};
use nervix_wasm::{
    WasmAckSidecar, WasmAckToken, WasmBranchInit, WasmEnvelope, WasmOutputColumnRef, WasmOutputRow,
    WasmRoutedOutput, WasmRuntime, WasmRuntimeConfig,
};
use ordered_float::OrderedFloat;
use sorted_vec::SortedSet;
use thiserror::Error;
use tracing::{debug, info, trace, warn};
use upon::Engine as TemplateEngine;

#[cfg(test)]
use crate::registry::ActiveGraph;
#[cfg(test)]
use crate::runtime_schema::test_runtime_row;
use crate::{
    ConfiguredFaultInjection, cluster,
    emitter_execution_plan::{EmitterExecutionPlan, EmitterOrderingGroupPlan, EmitterRoutePlan},
    emitter_start_plan::*,
    memory_accounts::MemoryAccounts,
    metrics::{
        BatchMetricsHandle, BranchEvictionReason, ClientIngestorSeries, EmitterAttemptOperation,
        EmitterAttemptOutcome, EmitterFinishOutcome, EmitterInteractionMetrics, EmitterOpenOutcome,
        EmitterRetryCause, IngestorQuiesceMetrics, MessageMetricsHandle, NodeBatchMetricsSpec,
        NodeInputMetricsHandle, NodeMessageErrors, RelayMetricsHandle, RuntimeMetrics,
        RuntimeMetricsSnapshot,
    },
    registry::{
        BranchAckBoundary, ClientIngestorPlan, ClientIngestorStartPlan, DomainActivationPlan,
        DynamicExecutionUpdate, EndpointIntakeStartPlan, EndpointRequestPlan, EntitySwapExecution,
        ErrorArmActionSpec, ErrorArmSpec, ErrorArmsSite, ErrorArmsSpec, ErrorArmsSpecs,
        ExecutionDelta, ExecutionNode, ExecutionRevision, ExecutionUnit, GeneratorExecutionPlan,
        GeneratorRoutePlan, HttpEndpointIngestorStartPlan, HttpIngestorStartPlan,
        HttpRequestIngestorStartPlan, IngestorConnectorPlan, IngestorInputPlan, IngestorSpec,
        IngestorStartPlan, KafkaIngestorStartPlan, KafkaOffsetPlan, KafkaTopicIngestorStartPlan,
        LookupResourcePlan, LoweredConstruction, MessageErrorCompileSchemas, MessageErrorRouteKey,
        MessageErrorRouteSpec, MqttIngestorStartPlan, MqttTopicIngestorStartPlan,
        NatsIngestorStartPlan, NatsStreamIngestorStartPlan, NatsSubjectIngestorStartPlan,
        ParametrizedProcessorNodeSpec, ParametrizedProcessorOperationSpec,
        ParametrizedProcessorOutputSpec, ParametrizedProcessorOutputsSpec,
        ParametrizedProcessorSpec, PlannedClusterRevision, PlannedCodec, PlannedCodecWireFormat,
        PlannedDomainChange, PlannedEntryRoute, PlannedRouteParametrization,
        PlannedSignalingProtocol, PrometheusIngestorStartPlan, PrometheusQueryIngestorStartPlan,
        PulsarIngestorStartPlan, PulsarTopicIngestorStartPlan, RabbitMqIngestorStartPlan,
        RabbitMqQueueIngestorStartPlan, RedisIngestorStartPlan, RedisPubSubIngestorStartPlan,
        ReingestorInputPlan, ReingestorPlan, SqsIngestorStartPlan, SqsQueueIngestorStartPlan,
        SwapStopStage, SyslogIngestorStartPlan, SyslogListenerIngestorStartPlan,
        TransportInputPlan, WasmModulePlan, WebsocketsConnectionIngestorStartPlan,
        WebsocketsEndpointIngestorStartPlan, WebsocketsIngestorStartPlan, ZeroMqIngestorStartPlan,
        ZeroMqPullIngestorStartPlan,
    },
    resource::ResourceStore,
    runtime_ack::{
        AckCompletion, AckConfirmationReading, AckOutcome, AckProgress, AckRequiredWait,
        AckRootTracker, AckSet, AckWaitOutcome, RootCounts,
    },
    runtime_schema::{
        CodecError, CompiledCodec, CompiledSchema, JsonDecoder, ProtobufCodecDescriptors,
        ProtobufDescriptorPool, RuntimeProjectionComponent, RuntimeRecordBatch,
        RuntimeRecordBatchBuilder, RuntimeRecordMetadata, RuntimeRow, RuntimeSchemaError,
        RuntimeSchemaOperation, RuntimeValue, RuntimeValueColumn, RuntimeValueLocation,
        RuntimeVmOperation, ValueLimit, compile_codec_spec_with_protobuf, compile_schema,
        decode_with_codec, parse_as_type_from_arrow, runtime_value_from_arrow_array,
    },
    task_shutdown::JoinShutdown as _,
};

#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub mod admitted_work_benchmark;
#[cfg(test)]
mod arrow_column_cases;
mod backup_capture_fence;
mod backup_state;
mod branch_aggregated_state;
mod branch_buffering;
mod branch_checkpoint_catalog;
mod branch_key;
mod branch_key_order;
mod branch_lifecycle_state;
mod branch_listing;
mod branch_lru_state;
mod branch_runtime;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub mod branch_table_benchmark;
pub(crate) mod branch_work;
mod capacity_attempt;
mod claimed_key_forgets;
mod claimed_lifecycle;
mod client_emitter;
mod client_ingestor;
mod correlator;
mod correlator_state;
mod deduplicator;
mod deduplicator_archive;
mod described_copies;
mod domain_clock;
mod domain_drain;
mod domain_execution;
mod domain_holdings;
mod domain_rebuild;
mod domain_rest;
mod domain_stop;
mod emitter_buffer;
mod emitter_client;
mod emitter_connectors;
mod emitter_encoding;
mod emitter_envelope;
mod emitter_http_requests;
mod emitter_lifecycle;
mod emitter_lost_in_flight;
mod emitter_ordering_group;
mod emitter_publishing;
mod emitter_record_writes;
mod emitter_remote_consumers;
mod emitter_retry;
mod emitter_row_writes;
mod emitter_store_values;
mod emitter_supervision;
mod emitter_swap;
mod emitter_task;
mod emitter_task_programs;
mod emitter_values;
mod endpoint;
mod endpoint_acknowledgement;
mod endpoint_pause;
mod endpoint_route_table;
mod entity_drop;
mod entity_gate;
mod entity_swap;
mod entity_swap_restore;
mod entrypoint_routes;
mod error;
mod events;
mod execution_build_error;
mod fault_injection;
mod filter_map;
mod force_flush;
mod forced_recovery_decision;
mod generator;
mod handoff_releases;
mod held_batches;
mod held_rows_journal;
#[cfg(test)]
pub(crate) mod hostname_fixtures;
mod hostname_switch;
pub(crate) use hostname_switch::HostnameSwitch;
mod inferencer;
mod inferencer_admission;
#[cfg(test)]
pub(crate) use inferencer::OnnxEnvironmentError;
pub use inferencer::OnnxRuntimeTelemetry;
#[cfg(any(test, feature = "benchmarks"))]
pub(crate) use inferencer::loaded_onnx_environment;
pub(crate) use inferencer::{OnnxRuntimeLoad, load_onnx_runtime};
mod inferencer_archive;
#[cfg(any(test, feature = "benchmarks"))]
#[doc(hidden)]
pub mod inferencer_benchmark;
mod inferencer_observation;
mod inferencer_state;
mod inferencer_state_inspection;
pub(crate) use inferencer_archive::CapturedInferencer;
#[cfg(test)]
mod held_memory_tests;
#[cfg(test)]
mod idle_branch_memory_tests;
mod ingest_decoding;
mod ingest_group;
mod ingest_metadata;
#[cfg(test)]
mod ingest_payload_tests;
mod ingest_rate_limit;
mod ingest_task_handles;
mod ingestion_time;
mod ingestor_quiesce;
mod ingestor_start;
mod ingestors;
mod installation_wait;
#[cfg(test)]
mod installed_revision_fixtures;
mod internal_batch;
mod internal_batch_packing;
mod internal_batch_payloads;
mod kafka_offset_state;
mod kafka_offset_transfer;
mod kafka_start;
mod lifecycle_offers;
mod local_drain;
mod local_save;
mod lookup_hash_map;
mod lookup_loading;
mod lost_branches;
mod lost_owners;
mod lsm_sequence;
mod materialized_partition_moves;
mod materialized_read;
mod materialized_snapshot;
mod materialized_state;
mod materialized_unit_watch;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub mod materialized_update_benchmark;
mod materialized_wait;
mod message_error;
mod message_error_arms;
mod message_error_decode;
mod message_error_delivery;
mod message_error_plan;
mod message_error_program;
mod native_checkpoint_encoding;
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod native_checkpoint_inspection;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod native_checkpoint_properties;
mod node;
mod node_drop;
mod node_settings;
mod observability;
mod ownership_handoff_error;
mod parametrizer_partition;
pub(crate) use parametrizer_partition::BranchWasmLifetime;
mod partition_claims;
mod partition_holdings;
mod partition_key_handover;
mod partition_key_offers;
mod partition_retirement;
mod planning;
mod pooled_emitter_clients;
mod processor_branch_activity;
#[cfg(any(test, feature = "benchmarks"))]
#[doc(hidden)]
pub mod processor_branch_benchmark;
mod processor_branch_events;
mod processor_branch_restore;
mod processor_branch_task;
mod processor_creation;
mod processor_key_columns;
mod processor_output;
mod processor_partition_moves;
mod processor_parts;
mod processor_plan_binding;
mod processor_state_inspection;
mod processor_template;
mod processor_unit_steps;
mod processor_wasm_state_reset;
mod processors;
mod published_generation;
mod reconnect_backoff;
mod record_metadata;
mod reingestor;
mod relay_batch;
mod relay_batch_delivery;
mod relay_batch_parts;
mod relay_binding;
mod relay_boundary;
mod relay_branch_readers;
mod relay_channel;
mod relay_delivery_charge;
mod relay_forwarding;
mod relay_held_messages;
mod relay_inputs;
mod relay_interaction;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub mod relay_interaction_benchmark;
mod relay_part;
mod relay_processor_node;
mod relay_readers;
mod relay_receiving;
mod relay_refusal;
mod relay_repartition;
mod relay_send_attempts;
mod relay_sending;
mod relay_slicing;
mod relay_state_task;
mod relay_subscription;
mod relay_transit;
mod relay_unit;
mod relay_waits;
mod remote_ack_owner;
mod remote_ack_registrar;
mod remote_ack_watcher;
mod remote_dispatch;
mod remote_unit_watch;
mod reorderer;
mod reorderer_state;
mod replicated_branch_state;
mod required_wait_queue;
mod resources;
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod revision_index_inspection;
pub(crate) use resources::RuntimeResourceError;
mod connector_host_settings;
mod row_acks;
mod runtime_lifecycle;
mod runtime_settings;
pub use connector_host_settings::{
    ConnectorHostSettingOverrides, ConnectorHostSettings, ConnectorHostSettingsError,
    PartitionTopologyPollInterval,
};
mod schedule_apply;
mod snapshot_staging;
pub(crate) mod state_inspection_exchange;
mod state_inspection_read;
mod state_left_behind;
pub(crate) mod state_row_update;
pub(crate) mod state_table_filter;
pub(crate) mod state_table_read;
mod swap_stops;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub mod task_handle_benchmark;
mod task_status;

mod scheduled_node;
mod shared_clients;
mod shared_loads;
mod signaling_protocols;
mod state_assignment;
pub(crate) mod state_change;
mod state_checkpoint_transfer;
mod state_count;
mod state_memory;
mod state_replication;
mod state_snapshot_exchange;
mod state_snapshot_transfer;
mod state_store;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub mod state_unit_benchmark;
mod stop_step;
pub(crate) use stop_step::RuntimeStopStep;
#[cfg(test)]
mod checkpoint_server_fixtures;
mod stored_revision;
mod subscription_interests;
mod subscription_predicate;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod test_fixtures;

pub(crate) use backup_state::{
    BackupBranchLifecycleEntry, BackupCut, BackupKafkaPartitionOffset, BackupStateCaptureError,
    CapturedBranchState, CapturedBranchStateKind, CapturedDomainState, CapturedGuestSave,
    CapturedMaterializedRelay, CapturedMaterializedState, CapturedNativeMetadata,
    CapturedStoredMaterializedRelay, RESTORE_STATE_CHUNK_BYTES, RESTORE_STATE_WORKING_BYTES,
    RestoredRuntimeState, write_restored_branch_lifecycle, write_restored_kafka_offsets,
};
use branch_aggregated_state::{
    BranchAggregatedRuntimeStateSnapshot, ReplicatedBranchAggregatedState,
    decode_branch_aggregated_snapshot, encode_branch_aggregated_snapshot,
};
use branch_buffering::{
    BranchBufferDeadline, BranchBufferTimer, BranchBufferTimingError, BranchBufferTimingResult,
    RouteOutputError, RuntimeFlushPolicy, RuntimeInputCollectPolicy, RuntimeInputCollector,
    RuntimeWake, wait_for_branch_buffer_deadlines,
};
pub(crate) use branch_key::BranchScope;
pub(crate) use branch_key_order::BranchKeyOrder;
use branch_lifecycle_state::{BranchLifecycleCheckpoint, ReplicatedBranchLifecycle};
use branch_listing::{ContinuedCopy, ListConfirmation, ListedLifetime, UnitBranchLists};
use branch_lru_state::{
    BranchLifecycle, BranchLruSnapshotError, ClaimedCopy, ListedBranch, StoredBranch,
    StoredLifecycle, StoredTransition, decode_branch_lru_snapshot, encode_branch_lru_snapshot,
};
use branch_runtime::{
    BranchRuntime, BranchRuntimeMetrics, IngestorRouteRuntime, MaterializedDomainHandles,
    PendingMaterializedBatch, RouteStop, branch_lru_placement, flush_branch_junction,
    persist_branch_lru_snapshot, publish_branch_lru_snapshot,
};
use branch_work::{BranchHold, BranchWork, WorkOrigin};
use capacity_attempt::AttemptProgress;
#[cfg(test)]
pub(crate) use client_emitter::ClientAttemptFailure;
pub(crate) use client_emitter::{
    ClientEmitterAnswer, ClientEmitterAttempts, ClientEmitterDelivery, ClientEmitterDescription,
    ClientEmitterEndpoint, ClientEmitterPayload, ClientEmitterRefusal, ClientEmitterResponder,
    ClientEmitterResult,
};
pub(crate) use client_ingestor::{
    ClientIngestorGauges, ClientProducerEvent, ClientProducerEvents, ClientProducerHandle,
    ClientProducerOpenRequest, ClientProducerRetention, ClientSubmissionId, OpenedClientProducer,
};
use correlator::{
    ArrivingKeys, CorrelationKeyValue, CorrelatorBranchState, CorrelatorError,
    CorrelatorMatchedBatch, CorrelatorOutputCompileContext, CorrelatorOutputContext,
    CorrelatorPendingMessage, CorrelatorSide, CorrelatorSideInputs, CorrelatorTimeoutContext,
    compile_correlator_key_programs, correlator_arriving_keys, enqueue_correlator_output,
    evaluate_correlator_output_batch, handle_correlator_timeout_action,
};
use correlator_state::{
    CorrelatorStateLayout, ObservedRelay, ReplicatedCorrelatorState, WaitingRecordsPublisher,
};
use deduplicator::{
    AdmittedKey, CompiledDeduplicatorKeyProgram, DeduplicatorKey, DeduplicatorKeyspace,
    PublishedDeduplicatorKey, ReplicatedDeduplicatorState, RowAdmission,
    compile_deduplicator_key_program,
};
pub(crate) use deduplicator_archive::{
    ArchivedDeduplicatorKeys, CapturedDeduplicatorKeyspace, DeduplicatorArchiveError,
};
use domain_clock::{
    DomainCadenceOccurrence, DomainCadenceStart, DomainStopping, LogicalDeadline, PausedUnits,
    checked_add_duration_to_timestamp, wait_for_branch_deadline,
};
#[cfg(test)]
use domain_execution::DomainRouting;
pub(crate) use domain_execution::{
    CommittedClockInstallation, DomainRoutingCache, SharedDomainRouting,
};
use domain_execution::{
    DomainExecution, DomainRoutingError, DomainRoutingSnapshot, MessageErrorCounters,
    ObservedDomainTick, RelayUnitRef, RuntimeDomainState,
};
#[cfg(all(test, feature = "shuttle"))]
pub(crate) use domain_stop::ShuttleStoppingEmitter;
use emitter_buffer::{
    DeliveredAcknowledgements, EmitterBatchBuffer, EmitterBufferedMessages, EmitterHeldMessages,
    EmitterPublication, EmitterPublishBatch, ErrorRouteInputs, PublishReport, RouteSourceRows,
    RowToPack, SourceRecords,
};
use emitter_client::{ClientConsumerConnector, ClientPayload};
use emitter_connectors::EmitterConnectorStarter;
use emitter_encoding::EncodedRecordEmitter;
use emitter_envelope::{CompiledEnvelope, EnvelopeError, EnvelopeInput, RowEnvelopes};
use emitter_lost_in_flight::LostInFlightRows;
use emitter_ordering_group::{CompiledOrderingGroup, OrderingGroupError, OrderingGroups};
use emitter_publishing::{
    EmitterConnector, EmitterConnectorState, EmitterPublishBatchOwner, EmitterPublishControl,
    EmitterPublishFailure, EmitterPublishResult, RejectedEmitterRecord, RejectedRecordInput,
    emitter_publish_failure, emitter_unavailable_reason, finish_rejected_records, route_row_error,
    row_execution_time,
};
use emitter_record_writes::{
    CheckedPreparation, EncodedPayload, PreparedHttpRequest, PreparedPayloads, RowAnswers,
    RowPreparationViolation, RowRequestAnswers, RowRequestDivisionViolation, RowRequestStore,
};
use emitter_retry::{
    EmitterAcknowledgements, EmitterRetryDeferral, EmitterRetrySchedule, EmitterRetryWait,
    emitter_retry_wait,
};
use emitter_row_writes::{MappedRowWriteEmitter, RowRefusalViolation, RowWriteStore};
use emitter_supervision::{
    EmitterRetryKind, EmitterRetryStatus, EmitterStartError, EmitterTaskCommand,
    ScheduledEmitterTask, clear_emitter_stop_signal,
};
use emitter_task::{
    EmitterConnectorContext, EmitterRuntimeError, EmitterRuntimeResult, emitter_error_message,
    emitter_publish_error_is_retryable, emitter_report,
};
use emitter_task_programs::EmitterTaskPrograms;
use emitter_values::{
    MappedRequestEmitter, MappedRowEmitter, MappedValuesProjection, MappedValuesProjectionInit,
    ProjectedValueRows,
};
pub(crate) use endpoint::{
    EndpointDispatchOutcome, EndpointPayload, HttpEndpointRequestMetadata, ResolvedEndpointRoute,
    WebsocketsEndpointFrameMetadata,
};
use endpoint::{EndpointIngestBinding, EndpointRoute, HttpRouteKey, RoutedEndpoint};
use endpoint_acknowledgement::EndpointRequestPolicy;
pub(crate) use endpoint_acknowledgement::{EndpointRequestOutcome, EndpointRequestReply};
pub(crate) use endpoint_pause::EndpointFramePause;
pub(crate) use endpoint_route_table::EndpointResolution;
use endpoint_route_table::{EndpointBinding, EndpointIntakeRoute, EndpointIntakeRoutes};
use entity_gate::{
    BranchQuiesceGauges, DomainActivityGuard, EntityGateOperation, EntityGateTasks, HandOver,
    NodeQuiesceCounters, NodeQuiesceInputs, NodeQuiesceWorkGuard, OutputBufferQuiesceGauge,
    OwnershipHandoffFreezeState, OwnershipHandoffFreezeWatch, TaskStopOutcome, TaskStopWait,
};
pub(crate) use entrypoint_routes::EntrypointBindingError;
use entrypoint_routes::{
    BoundEntryRoute, BoundIngestorRoutes, BoundReingestorInput, BoundReingestorRoute,
    BoundRouteParametrization, RelayRuntimeHandles,
};
pub(in crate::runtime) use events::RuntimeEvents;
use filter_map::{
    ExecutedFilterMap, FilterMapBatchInputs, FilterMapOutcomeInputs, InferencerFilterMapTensors,
    ProgramRun, VmUninitializedInput, append_filter_map_nested_value, evaluate_filter_map_on_batch,
    evaluate_parametrization_program, execute_emitter_filter_map,
    execute_filter_map_program_on_batch, expression_reads_sensitive_source,
    plan_filter_map_messages, settle_emitter_filter_map,
};
use force_flush::{
    DomainForceFlush, DomainForceFlushCompletion, DomainForceFlushParticipant,
    IngestorAckRootTrackers,
};
use generator::{GeneratorTask, GeneratorTaskSpec};
use held_rows_journal::{HeldEntry, HeldRowsJournal, HeldRowsSnapshot};
use inferencer_state::ReplicatedInferencerState;
use ingest_decoding::{
    BatchDecoding, BatchPayload, DecodeEvent, PayloadDecodeFailure, decode_whole_payload,
};
use ingest_group::{
    BoundIngestor, BoundIngestorInput, ClientBatchDispatch, ClientBatchMetadata, EntrypointInput,
    IngestGroupContext, IngestGroupDispatch, IngestRouteCollector, IngestRun, IngestorDependencies,
    IngestorRouteRuntimes, PayloadRoot, RefusedPayloadBytes, RequestIntake,
    prepare_parametrized_entrypoint_input,
};
use ingest_metadata::{
    BRANCH_NAMESPACE, INGEST_METADATA_NAMESPACE, INGEST_PAYLOAD_NAMESPACE,
    IngestHeaderFunctionInjector, IngestMetadataBuilders, IngestMetadataError,
    IngestMetadataProjection,
};
use ingest_rate_limit::{
    AllowanceDecision, BoundRateLimit, PayloadCost, RateLimitRejection, RateLimitReporting,
    UnitAllowance,
};
pub(in crate::runtime) use ingestor_quiesce::{
    BufferedIngestMetadata, BufferedIngestPayload, IngestorQuiesceCause, IngestorQuiesceControl,
    IngestorQuiesceEnd, IngestorQuiesceIntake, MemoryPressurePause,
};
use ingestor_quiesce::{
    IngestorInstanceReadiness, IngestorRetryStatus, IngestorStatus, RuntimeReconnectStatus,
};
use ingestor_start::{IngestorRuntime, IngestorUnitStop};
use internal_batch_payloads::{PreparedPayload, PreparedWrite};
use kafka_offset_state::{
    KafkaOffsetSnapshotInstaller, KafkaOffsetStateAssignment, KafkaOffsetStateOriginator,
    KafkaOffsetStatePersistence, OffsetReplicaWaitEnd, ReplicatedKafkaOffsetState,
    UnitOffsetOriginator,
};
pub(crate) use local_drain::LocalDomainDrainStatus;
use local_drain::LocalIntake;
use local_save::NodeSave;
pub(crate) use local_save::{DomainsElsewhere, EndedSave, LocalSave, LocalSaveReport};
use lookup_hash_map::{
    LookupHashMapCall, LookupHashMapCallKey, collect_program_field_refs,
    compile_lookup_hash_map_calls, rewrite_lookup_hash_map_program,
};
pub(crate) use materialized_snapshot::{
    IdentitySection, MaterializedGeneration, MaterializedGenerationRecord, SealedContainer,
};
use materialized_snapshot::{
    RestoredMaterializedSnapshot, SealedSource, empty_sealed_container, inspect_sealed_container,
};
use materialized_state::{
    MaterializedRelaySnapshotInstaller, MaterializedRelayStateAssignment,
    MaterializedRelayStateOriginator, MaterializedRelayStatePersistence,
    MaterializedRelayStateRead, ReplicatedMaterializedRelayState,
};
use message_error::{
    InvalidOutputRows, MessageErrorFailure, MessageErrorSourceContext,
    SingleRecordFilterMapOutcome, captured_partial_output, finalized_partial_output,
    planned_message_error, raised_message_error, vm_partial_output_row_to_runtime_batch,
};
use message_error_arms::{MessageErrorHandling, MessageErrorOutcome};
use message_error_delivery::{
    MessageErrorDelivery, MessageErrorRouteRuntime, MessageErrorRouteTarget,
};
use message_error_plan::{
    BoundErrorArm, BoundErrorArmAction, BoundErrorArms, BoundMessageErrorRoute,
    MessageErrorRouteBindingContext,
};
use message_error_program::MessageErrorProgramScope;
use nervix_connector::DomainOffsetPosition;
pub(in crate::runtime) use nervix_models::IngestorMetadataDeclaration;
use nervix_models::{DeduplicatorName, ReingestorName};
pub(in crate::runtime) use node::{RuntimeInner, RuntimeInnerHandle, WeakRuntime};
use node_drop::NodeDrop;
use planning::{
    ProcessorPlanBindingContext, bind_published_processor_plans,
    materialize_ingestor_route_template, parse_branch_flush_policy, parse_input_collect_policy,
};
use processor_branch_restore::{
    PendingProcessorBranchRestore, ProcessorBranchRestoreAttempt, UnitRestore,
};
use processor_branch_task::{
    PreparedProcessorBranch, ProcessorBranchCommand, ProcessorBranchHandoff,
    ProcessorBranchLifetime, ProcessorBranchTask, ProcessorBranchTaskError,
    ProcessorCheckpointPurpose, ProcessorNodeCommand, ProcessorSnapshotRequest, ProcessorUnitRead,
    SpawnedSnapshotTask, UnitCheckpointPurpose,
};
pub(in crate::runtime) use processor_branch_task::{
    ProcessorRuntimeContext, spawn_processor_node_runtime,
    spawn_processor_node_runtime_with_handoffs,
};
use processor_creation::{Followed, FollowedDecisions};
use processor_output::{
    PendingProcessorOutputBatch, PendingProcessorOutputMessageError, ProcessorMaterializedState,
    ProcessorOutputBatchScope, ProcessorOutputDispatchContext, ProcessorOutputError,
    dispatch_processor_output, dispatch_processor_outputs, flush_all_processor_outputs,
    flush_due_processor_outputs, pending_output_batches_by_key,
};
use processor_partition_moves::ProcessorBranchSlot;
use processor_parts::{HeldBranch, ProcessorBranchesRead, ProcessorParts};
pub(crate) use processor_state_inspection::{
    BranchStateReadError, ProcessorStatePageError, ProcessorStateTableFilter,
};
use processor_state_inspection::{
    HeldCorrelatorRecord, HeldReordererBatch, HeldRowsView, RouteFlush, SelectedStateBranch,
    answer_branch_state,
};
use processor_template::{
    BranchWasmGeneration, MaterializedDependencyResolution, ProcessorInputFilterKind,
    ProcessorTemplateError, RetainedStateOpening, wasm_guest_call_schemas,
    wasm_instance_next_deadline,
};
use processors::{
    BranchTemplate, CompiledCorrelatorKeyProgram, CompiledCorrelatorKeyPrograms,
    CompiledCorrelatorOutputProgram, CompiledInferencerInputProgram, CompiledReordererProgram,
    CompiledWindowAggregateProgram, FilterMapPlan, IngestorRouteTemplate, JunctionFlushContext,
    NewRowRoots, OwnOutput, PlannedGeneralError, PlannedGeneralFailure, PlannedGeneralResult,
    PlannedMessageError, PlannedSidecar, ProcessorCompileError, ProcessorLiveStateError,
    ProcessorMaterializedError, ProcessorPlanRevision, ProcessorUnitRevision, ProgramName,
    PublishedProcessorPlan, RelayProcessorNode, RelayProcessorOperationNode,
    RelayProcessorOperationTemplate, RelayProcessorOutputNode, RelayProcessorOutputTemplate,
    RelayProcessorOutputsNode, RelayProcessorOutputsTemplate, RelayProcessorRelayTemplate,
    RelayProcessorTemplate, ReorderKeyPart, ReordererOrdering, ReordererOutputBuffer,
    ReordererRowOrder, WasmAckContext, WasmAckMap, WasmCompiledBranchProcessor, WasmFlushContext,
    WasmHeldInputs, WindowBounds, WindowClosing, WindowFlushContext,
};
pub(in crate::runtime) use reconnect_backoff::{AcknowledgementKeepalive, RuntimeReconnectBackoff};
use record_metadata::RecordMetadataColumns;
use reingestor::{PlannedReingestorInput, ReingestorRuntimes, ReingestorTask};
use relay_batch::build_stream_record_batch_preserving_acks;
use relay_binding::BranchesOwner;
use relay_boundary::{
    BranchRelayDispatchGateLease, ConcreteRelayRuntime, ConcreteRelayRuntimeBuild, ReadUnits,
    RelayBoundaryBuilder, RelayBoundaryFanout, RelayBoundaryFanoutMap, RelayBoundaryServices,
    RelayOutboundSlot, RelayOwnerRoutes, RelayShared, RelayUnitOwner, RemoteRuntimeConsumers,
    SwapHandoffGuard, addressable_count,
};
pub(in crate::runtime) use relay_channel::{
    OwnedRelayDispatchPermit, RelayDispatchGate, RelayDispatchGateLease,
};
use relay_inputs::UnitInputs;
use relay_interaction::{
    RelayInteraction, RelayInteractionCommand, RelayInteractionEvent, RelayInteractionFailure,
    RelayInteractionInput,
};
use relay_part::{PartUse, RelayEnd};
use relay_processor_node::RelayProcessorError;
#[cfg(any(test, feature = "benchmarks"))]
use relay_readers::ReadersOnlyRelay;
use relay_readers::{ReaderBacklog, RelayRuntimeFanIn, RelayTryRecv};
pub(in crate::runtime) use relay_refusal::{RelayDispatchResult, RelayRefusal, RelayRejection};
use relay_state_task::{RelayStateTask, RelayStateTaskSpec};
use relay_transit::{RelayAdmissions, RelayDeferredAdmission, RelayTransit};
use relay_unit::{RelayHold, RouteChange};
use remote_ack_owner::RemoteDispatchRegistry;
use remote_dispatch::{RemoteDispatcher, SharedRemoteAckTiming};
use reorderer::{
    HeldRowsCopy, ReordererFlushContext, ResumedRowTarget, RowKey, flush_branch_reorderer_output,
};
use reorderer_state::{HeldRowSchemas, ReplicatedReordererState};
use row_acks::RowAcks;
pub(crate) use schedule_apply::CommittedRuntimeFacts;
use scheduled_node::{
    EmitterTaskBuildDeps, EmitterTaskDeps, ExecutionBuildDeps, PlacedNodeState, PlacementTasks,
    ScheduledNodePlacement, ScheduledNodeTask,
};
pub(in crate::runtime) use shared_clients::SharedClientError;
pub(crate) use snapshot_staging::{
    CountedOutput, EncodedPart, EncodingDestination, InOrder, LateParts, LatePartsOutput,
    MeasuredOutput, Measuring, PieceOutput, SnapshotStaging, SnapshotStagingError, StagedArtifact,
    StagedAssembly, StagedAssemblyBuilder, StagedAssemblyReader, StagedDestination,
    StagedSnapshotWriter, StagedVolume, StagedVolumeWriter, StagingClaim, StagingNeed,
    StagingReservation, VolumePart,
};
use snapshot_staging::{SnapshotStagingLimits, StagingAttempt};
use state_replication::{
    ActivatedRuntimeStateHandoff, CheckpointWriter, PreparedForcedRuntimeStateRecovery,
    PreparedRuntimeStateHandoff, PreparedRuntimeStateSnapshot, PublishedBranchState,
    ReplicaAcknowledgementGates, RestorableBranchLifecycle, ResumedCopy,
};
pub(in crate::runtime) use state_store::{
    ForcedRuntimeStateRecoveryAuthorization, ForcedRuntimeStateRecoveryIdentity,
    ForcedRuntimeStateRecoveryTransition, RuntimeState, RuntimeStateHandoffTransition,
    RuntimeStateKind, RuntimeStateOperationError, RuntimeStateResult, RuntimeStateStore,
    ScheduledStateIdentity, StateAssignmentAuthority, StateAssignmentBinding, StateAssignmentToken,
    StateAuthorityError, StateCapability, StateIdentityError, StateRebinding,
    StateReplicationRoles, StoredStateIssue,
    copies::{CopySelection, HeldCopy},
    generation::CheckpointMetadata,
};
#[cfg(test)]
pub(in crate::runtime) use test_fixtures::STUPID_CHANNEL_CAPACITY_REMOVE_ME;
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
use test_fixtures::single_unit_base;
#[cfg(test)]
use test_fixtures::{
    EntrypointTestDomain, OptionalTestField, RoutedTestBatch, TOO_LONG_DURATION_TEXT,
    TWO_ITEM_TEST_CHANNEL_CAPACITY, TestIngestHeaders, TestWindow, accepted_large_value_batch,
    accepted_work_after_cpu_room, accepted_zero_charge_work_after_cpu_room,
    assert_no_runtime_events, attach_loopback_cluster, batch_value, bind_ingestor_route_for_test,
    branch_key, branch_lifecycle_snapshot, construction, domain, end_test_domain_stop,
    execute_filter_map_for_test, expression, forwarded_row, holder_start, ingest_metadata_for_test,
    install_test_domain_execution, install_test_domain_revision, install_test_domain_status,
    install_unpaced_test_domain, junction_branch_template, key_label, named, nonzero_capacity,
    offloaded_route_program, offloaded_vm_settings, paced_domain_state, parametrized_by,
    parametrizer_model, planned_entrypoints_for_test, processor_parametrized_by,
    publish_state_identity, publish_test_relay_routing, quiesce_test_batch, receiving_relay,
    row_value, runtime_with_dns, scheduled_model, scheduled_statement, scheduled_statements,
    scheduled_unit_without_reads, single_unit_forced_recovery_base, single_unit_target,
    source_answer, string_branch_key, tenant_parametrizer_schedule, test_correlation_key_plan,
    test_domain_clock, test_domain_clock_authority, test_event_relays, test_execution_revision,
    test_ingestor_quiesce_control, test_inherited_key_plan, test_junction, test_key_declaration,
    test_key_plan, test_named_parametrization, test_optional_schema, test_parametrization,
    test_partitioned_services_of, test_reader, test_relay_boundary_services,
    test_repartitioning_revision, test_schema, test_services_of, test_tenant_relay,
    test_topology_revision, u32_branch_key, unpaced_domain_state,
    unparametrized_subscription_definition, validate_wasm_test_output_groups,
    validate_wasm_test_outputs, value_of, valued_batch, vm_input_from_schema_rows,
    vm_input_from_test_rows, wait_for_persisted_runtime_state_lsm, wasm_generated_pool,
    wasm_guest_column, wasm_guest_stream, wasm_input_acks, wasm_input_for_records,
    wasm_input_for_values, wasm_test_generated_output, wasm_test_output, window_aggregate,
    window_outputs, window_plan, with_inherit_all,
};
#[cfg(test)]
pub(crate) use test_fixtures::{
    FilledCpuPlace, RecordInMotion, fill_room_for, single_worker_executor,
};
#[cfg(all(test, feature = "shuttle"))]
pub(crate) use test_fixtures::{RowHolder, let_the_raced_work_go_on, picked};
pub(in crate::runtime) use unit_course::{
    BranchCourse, OwedResults, ProvisionalCourse, UnitCourse,
};
use unit_sync::{AskedUnitSave, UnitCopies, UnitSaves};
pub(crate) use unit_sync::{SavedUnit, UnitSave, UnitSaveError};
use unit_tenure::UnitTenure;
pub(in crate::runtime) use vm_compile::{
    CompiledEmitterFilterMapProgram, CompiledParametrizationProgram, EmitterHeaders, KeyPartErrors,
    KeyProjectionKind, MaterializedFieldInterest, MaterializedLookupKeyMode,
    compile_emitter_filter_map_program,
};
use vm_compile::{
    CompiledMessageErrorSites, GeneratorSetProgramSchemas, OutputNamespaceInput, RouteProgram,
    RuntimeFilterScope, RuntimeVmCompileError, RuntimeVmCompileResult, RuntimeVmSchema,
    RuntimeVmSchemaPair, bind_ingestor_filter_map_program, bind_ingestor_measure_program,
    bind_parametrization_program, bind_processor_output_filter_map_program,
    bind_scoped_filter_program, compile_emitter_filter_map_part,
    compile_finalized_output_filter_program, compile_generator_set_program,
    compile_message_error_condition, compile_message_error_set_program,
    compile_processor_output_filter_map_program, compile_reorderer_program,
    compile_scoped_filter_program, compile_wasm_output_filter_map_program,
    compiled_message_error_sites, evaluate_constant_expression_vm,
    referenced_materialized_stream_bindings, relay_schema_for_routing, runtime_udf_compile_options,
    runtime_udf_signatures,
};
use vm_input::{
    SharedBatchColumns, VmInputProjectionSources, compute_lookup_hash_map_columns,
    project_vm_input_batch, relay_state_snapshot_from_side_inputs, runtime_values_input_column,
    vm_output_value, vm_typed_batch_selected_rows_to_runtime_batch,
    vm_typed_batch_to_runtime_batch,
};
use wasm_checkpoint::{
    WasmCallbackCompletion, WasmCallbackHolds, save_wasm_guest_for_handoff,
    wasm_callback_decided_tokens,
};
pub(crate) use wasm_guest_state_reset::GuestWasmStateResetRequest;
use wasm_guest_state_reset::{
    PendingGuestWasmStateResets, WaitingWasmRequest, WasmGuestStateResetContext,
    WasmGuestStateResetFence, refuse_fenced_wasm_branch_input, request_wasm_guest_state_reset,
};
use wasm_output::{
    WasmCallbackOutput, WasmMaterializedOutput, WasmOutputContext, WasmOutputDispatch,
    dispatch_wasm_output_envelopes,
};
pub(crate) use wasm_processor::WasmInstanceError;
use wasm_processor::{
    WasmBranchModule, WasmLiveInstance, WasmModuleFile, flush_branch_wasm_processor,
};
use wasm_state::{
    GuestSave, ObservedGuestState, ReplicatedWasmProcessorState, RestorableGuestState,
};
pub(crate) use wasm_state_recovery::WasmStateRecoveryRequest;
pub(crate) use wasm_state_reset::WasmStateResetPreparation;
use wasm_state_reset::{
    PreparedWasmStateReset, PreparedWasmStateResetBranch, WasmStateResetRuntimeError,
};
use window_accumulator::{
    RetainedWindowRows, WindowAccumulator, WindowAccumulatorPlan, WindowArgumentColumns, WindowRow,
};
pub(crate) use window_archive::{
    ArchivedRows, ArchivedWindow, CapturedWindow, WindowAccumulatorState, WindowArchiveError,
    WindowArgumentsBuilder, WindowCheckpointBuilder, WindowConversion, WindowDelayedRemoval,
};
use window_processor::{
    LastWindowCopy, WindowAdmission, WindowProcessorError, WindowProcessorState, WindowPublication,
    WindowRecoveries, evaluate_window_arguments, flush_ready_window_processor, message_timestamp,
    publish_window_processor_live_state, window_next_deadline,
};
pub(crate) use window_state::WindowCopy;
use window_state::{
    LinearHistogramDelayedRemovalSnapshot, ReplicatedWindowProcessorState,
    WindowAccumulatorSnapshot, WindowEntrySnapshot, WindowProcessorStateSnapshot, WindowSavePace,
};

#[cfg(test)]
use crate::registry::{PlannedModel, parametrized_node_specs_from_models};

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(crate) mod report_observer;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod running_graph;
mod unit_course;
mod unit_sync;
mod unit_tenure;
mod units_taken_away;
mod vm_compile;
mod vm_input;
mod wasm_checkpoint;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub mod wasm_checkpoint_benchmark;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub use state_replication::benchmark::{ReplicaCatchUpBenchmark, StateReplicationBenchmark};
mod wasm_guest_save;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod wasm_guest_save_properties;
mod wasm_guest_state_reset;
mod wasm_output;
mod wasm_processor;
mod wasm_state;
mod wasm_state_recovery;
mod wasm_state_reset;
mod window_accumulator;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub use window_accumulator::benchmark as window_sketch_benchmark;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub use window_accumulator::collection_benchmark as window_collection_benchmark;
#[cfg(feature = "benchmarks")]
#[doc(hidden)]
pub use window_accumulator::row_admission_benchmark as window_row_admission_benchmark;
mod published_processor_state_inspection;
mod window_archive;
#[cfg(test)]
mod window_checkpoint_cases;
mod window_processor;
mod window_state;
mod window_state_charge;

#[doc(hidden)]
pub use branch_key::BranchKey;
pub(crate) use branch_key::{BranchKeyShapeError, RelayPartitionError, RelayPartitioning};
#[cfg(feature = "testing")]
pub(crate) use domain_clock::WithdrawnDomainClock;
pub(crate) use domain_clock::{
    DomainClock, DomainClockAccessError, DomainClockLifecycle, DomainClockObserver,
    DomainExecutionSnapshot,
};
pub(crate) use domain_execution::LookupRuntime;
pub(crate) use domain_rest::DomainRestStatus;
/// Opaque runtime state capabilities used by paired API examples.
/// Read and installation capabilities can be retained independently. Materialized origination
/// transfers exclusive ownership to the executing task.
///
/// ```
/// use nervix_server::runtime::state_capability_compile_tests::KafkaOffsetStateRead;
/// fn retain(value: &KafkaOffsetStateRead) -> KafkaOffsetStateRead { value.clone() }
/// ```
///
/// ```
/// use nervix_server::runtime::state_capability_compile_tests::KafkaOffsetStateOriginator;
/// fn retain(value: &KafkaOffsetStateOriginator) -> KafkaOffsetStateOriginator { value.clone() }
/// ```
///
/// ```
/// use nervix_server::runtime::state_capability_compile_tests::KafkaOffsetSnapshotInstaller;
/// fn retain(value: &KafkaOffsetSnapshotInstaller) -> KafkaOffsetSnapshotInstaller { value.clone() }
/// ```
///
/// ```
/// use nervix_server::runtime::state_capability_compile_tests::MaterializedRelayStateRead;
/// fn retain(value: &MaterializedRelayStateRead) -> MaterializedRelayStateRead { value.clone() }
/// ```
///
/// ```
/// use nervix_server::runtime::state_capability_compile_tests::MaterializedRelayStateOriginator;
/// fn retain(value: MaterializedRelayStateOriginator) -> MaterializedRelayStateOriginator { value }
/// ```
///
/// An originating task keeps exclusive mutable ownership of its branch records.
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::MaterializedRelayStateOriginator;
/// fn duplicate(value: &MaterializedRelayStateOriginator) -> MaterializedRelayStateOriginator { value.clone() }
/// ```
///
/// ```
/// use nervix_server::runtime::state_capability_compile_tests::MaterializedRelaySnapshotInstaller;
/// fn retain(value: &MaterializedRelaySnapshotInstaller) -> MaterializedRelaySnapshotInstaller { value.clone() }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::KafkaOffsetSnapshotInstaller;
///
/// fn forbidden(installer: &KafkaOffsetSnapshotInstaller) {
///     let _ = installer.apply_committed_offset("events", 0, 1);
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::KafkaOffsetStateOriginator;
///
/// fn forbidden(originator: &KafkaOffsetStateOriginator, cancellation: &nervix_execution::Cancellation) {
///     let _ = originator.install_cancellable_snapshot(1, &[], cancellation);
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::KafkaOffsetStateRead;
///
/// fn forbidden(reader: &KafkaOffsetStateRead, cancellation: &nervix_execution::Cancellation) {
///     let _ = reader.install_cancellable_snapshot(1, &[], cancellation);
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::KafkaOffsetStateRead;
///
/// fn forbidden(reader: &KafkaOffsetStateRead) {
///     let _ = reader.apply_committed_offset("events", 0, 1);
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::MaterializedRelaySnapshotInstaller;
///
/// fn forbidden(installer: &MaterializedRelaySnapshotInstaller) {
///     let _ = installer.remove_key(&None);
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::MaterializedRelayStateOriginator;
///
/// fn forbidden(originator: &MaterializedRelayStateOriginator) {
///     let _ = originator.install(());
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::MaterializedRelayStateRead;
///
/// fn forbidden(reader: &MaterializedRelayStateRead) {
///     let _ = reader.install(());
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::state_capability_compile_tests::MaterializedRelayStateRead;
///
/// fn forbidden(reader: &MaterializedRelayStateRead) {
///     let _ = reader.remove_key(&None);
/// }
/// ```
///
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod state_capability_compile_tests {
    pub use super::{
        kafka_offset_state::{
            KafkaOffsetSnapshotInstaller, KafkaOffsetStateOriginator, KafkaOffsetStateRead,
        },
        materialized_state::{
            MaterializedRelaySnapshotInstaller, MaterializedRelayStateOriginator,
            MaterializedRelayStateRead,
        },
    };
}

/// Opaque domain clock capabilities used by paired logical and physical deadline examples.
///
/// ```
/// use nervix_server::runtime::clock_capability_compile_tests::{DomainClock, LogicalDeadline};
/// use nervix_primitives::sync::CancellationToken;
///
/// async fn forbidden(clock: &DomainClock, deadline: LogicalDeadline) {
///     drop(clock.wait_until(deadline, &CancellationToken::new()).await);
/// }
/// ```
///
/// ```compile_fail
/// use nervix_connector::physical_time::PhysicalDeadline;
/// use nervix_server::runtime::clock_capability_compile_tests::{DomainClock, LogicalDeadline};
/// use nervix_primitives::sync::CancellationToken;
///
/// async fn forbidden(clock: &DomainClock, deadline: PhysicalDeadline) {
///     let deadline: LogicalDeadline = deadline;
///     drop(clock.wait_until(deadline, &CancellationToken::new()).await);
/// }
/// ```
///
/// ```
/// use nervix_connector::physical_time::{PhysicalDeadline, PhysicalDeadlineCapability};
///
/// async fn forbidden(capability: PhysicalDeadlineCapability, deadline: PhysicalDeadline) {
///     capability.wait_until(deadline).await;
/// }
/// ```
///
/// ```compile_fail
/// use nervix_connector::physical_time::{PhysicalDeadline, PhysicalDeadlineCapability};
/// use nervix_server::runtime::clock_capability_compile_tests::LogicalDeadline;
///
/// async fn forbidden(capability: PhysicalDeadlineCapability, deadline: LogicalDeadline) {
///     let deadline: PhysicalDeadline = deadline;
///     capability.wait_until(deadline).await;
/// }
/// ```
///
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod clock_capability_compile_tests {
    pub use super::domain_clock::{DomainClock, LogicalDeadline};
}

/// Opaque compiled subscription predicates retain their validated input context.
///
/// ```
/// use nervix_server::runtime::subscription_predicate_capability_compile_tests::CompiledSubscriptionPredicate;
/// fn retain(predicate: CompiledSubscriptionPredicate) -> CompiledSubscriptionPredicate { predicate }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::subscription_predicate_capability_compile_tests::CompiledSubscriptionPredicate;
/// use nervix_vm::CompiledProgram;
///
/// fn forbidden(program: CompiledProgram) -> CompiledSubscriptionPredicate {
///     program.into()
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::subscription_predicate_capability_compile_tests::CompiledSubscriptionPredicate;
///
/// fn forbidden(predicate: CompiledSubscriptionPredicate) {
///     let _ = predicate.predicate;
/// }
/// ```
///
/// ```compile_fail
/// use nervix_server::runtime::subscription_predicate_capability_compile_tests::CompiledSubscriptionPredicate;
/// use nervix_vm::CompiledPredicate;
///
/// fn forbidden(predicate: CompiledPredicate) -> CompiledSubscriptionPredicate {
///     predicate.into()
/// }
/// ```
///
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod subscription_predicate_capability_compile_tests {
    pub use super::subscription_predicate::CompiledSubscriptionPredicate;
}

/// What the data plane exposes. Everything else this module and its submodules declare is
/// `pub(in crate::runtime)` or narrower, so the layers above reach the runtime only through the
/// names below.
pub(crate) use domain_holdings::{HeldMemorySample, SampledDomains};
pub(crate) use entity_gate::{
    DomainAlterGuard, DomainDrainStatus, EmitterPublishingDrainState, EmitterPublishingDrainStatus,
    EntityDrainStatus, EntityGateLease, EntityGateOperationError, HeldEntityDrain, OwnershipHold,
};
pub(crate) use error::{ApplicationWait, RuntimeError};
pub(crate) use events::RuntimeEvent;
use execution_build_error::{ExecutionBuildError, ExecutionStep};
pub(crate) use inferencer::{OnnxSessionOptions, onnx_environment};
pub(crate) use ingest_metadata::IngestFilterMapMetadata;
use ingest_task_handles::IngestTaskHandles;
pub(crate) use ingestor_quiesce::IngestorQuiesceCounters;
pub(crate) use ingestors::{
    IngestorStartError,
    mqtt::{MqttSessionRetirementPayment, MqttSessionRetirementPaymentError},
};
pub(crate) use message_error_decode::{DecodeRefuser, DecodeRejection, TransportPosition};
use message_error_decode::{DecodeRejections, RefusedPayload, RefusedPoll};
pub use nervix_models::{
    StateInspectionMaxRows, StateInspectionMaxSections, StateInspectionReadTimeout,
    StateInspectionSettings, StateInspectionSettingsError,
};
pub use node::{DEFAULT_TEMP_DIR, Runtime};
use observability::BranchMetricsMark;
pub(crate) use observability::{
    DataflowNodeTransientState, IngestorDescribe, IngestorRateLimitTotals,
    KafkaDomainOffsetDescribe,
};
pub(crate) use ownership_handoff_error::{OwnershipHandoffError, OwnershipHandoffResult};
pub(crate) use relay_batch::{RelayMessage, RelayRecordBatch};
#[cfg(test)]
pub(crate) use relay_subscription::SessionsOnlyRelay;
pub(crate) use relay_subscription::{
    RelaySubscriptionDefinition, RelaySubscriptionReceiver, SubscribedBatch,
};
use relay_subscription::{RelaySubscriptionRefusal, RelaySubscriptions};
pub(crate) use remote_dispatch::trace_relay_admission_step;
pub(crate) use runtime_settings::RuntimeEnvironment;
pub use runtime_settings::{RestoreStagingMaxBytes, RuntimeSettings, StateSnapshotInterval};
use state_assignment::{CheckpointOwners, ScheduledStateAssignment, SharedStateAssignment};
pub(crate) use state_inspection_read::StateCountError;
pub(crate) use state_replication::{OwnershipHandoffActivationFailure, StateSyncAck};
pub(crate) use state_snapshot_transfer::{DescribeStateSnapshot, FetchStateSnapshot};
pub(crate) use state_store::{
    CheckpointLineageHandle, PersistedRuntimeStateEntry, RuntimePersistenceError,
    RuntimeStatePlacement,
    restored_uploads::{RestoredUploadIdentity, UploadStart},
    staging_signals::RestoreStagingWork,
};
#[cfg(test)]
pub(crate) use subscription_interests::AdvertisedSubscriptionInterest;
pub(crate) use subscription_interests::SubscriptionInterestIndex;
pub(crate) use subscription_predicate::{
    CompiledSubscriptionPredicate, SubscriptionPredicateCompileContext,
    compile_subscription_predicate, execute_subscription_predicate_on_record,
};
pub(crate) use vm_compile::{
    CompiledDomainUdfs, CompiledProgramWithMaterializedInterest, MaterializedProgramInterest,
    RuntimeMaterializedRelaySpec, RuntimeVmCompileContext,
};
