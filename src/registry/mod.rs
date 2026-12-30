//! The decisions a cluster makes about Models, before anything runs.
//!
//! Layer: decisions.
//!
//! - **Owns.** The view of every domain's committed Models and active execution graph built from
//!   one admitted revision, validation of domains, references, schemas, branches, capabilities and
//!   execution contracts, transaction mutation planning, placement and relocation, and the
//!   assignment of nodes to cluster members.
//! - **Depends on.** The vocabulary, the dataflow-graph description, the VM and the UDF host to
//!   type-check what it validates, and the WASM host's charge for a table slot to plan memory.
//! - **Must not know.** How a validated node runs. No Tokio task, no Arrow batch, no connector and
//!   no branch-local state belongs here, and a decision must be computable without a cluster.
//!
#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

mod branch_ownership_decision;
mod branch_state_schemas;
pub(crate) use branch_ownership_decision::{
    BranchLifetimeDecision, BranchLifetimeIntent, BranchPlacementDecision, decide_branch_lifetime,
    decide_branch_placement,
};
mod cluster_parameters;
pub(crate) use cluster_parameters::{validate_model_parameters, validate_resource_parameters};
mod creation_order;
mod domain_activation_plan;
mod domain_state;
mod emitter_units;
mod entity_gate;
mod entity_hold_order;
mod entrypoint_plan;
mod error;
mod execution_revision;
mod graph;
mod graph_loop;
mod hostname_transfer;
mod inferencer_archive_plan;
mod ingestor_delivery;
mod ingestor_plan;
pub(crate) use inferencer_archive_plan::InferencerArchivePlan;
pub(crate) use ingestor_delivery::BrokerAcknowledgement;
mod ingestor_units;
mod memory_assessment;
mod memory_fit;
#[cfg(test)]
mod memory_fixtures;
mod memory_planning;
mod message_error_plan;
mod model_run;
mod mutation;
mod node_capacity;
mod node_rules;
pub(crate) mod node_selector;
mod ownership_fingerprint;
pub(crate) mod partition_epochs;
mod partition_topology;
mod placement;
mod processor_plan;
mod publication_rehearsal;
mod rate_limit_plan;
mod record_carriers;
mod references;
mod reingestor_plan;
mod relay_edges;
mod relocation;
mod resource_plan;
mod restore_plan;
mod schedule_delta;
mod scheduler;
mod standing_units;
mod state_left_behind;
mod swap_stop_order;
#[cfg(test)]
pub(crate) use scheduler::uniform_records;
mod unit_placement;
pub(crate) use memory_assessment::{PlacedMemory, PlannedChange, placed_memory};
pub(crate) use memory_fit::ServerMemory;
pub(crate) use memory_planning::MemoryPlanningError;
pub(crate) use scheduler::{DomainSchedulingInputs, MemoryPlacement, assign_server_listener_nodes};
#[cfg(test)]
pub(crate) mod test_fixtures;
mod transaction;
mod validation;
mod view;

pub(crate) use branch_state_schemas::{
    BranchStateSchemas, WindowAccumulatorShape, WindowStateSchemas, WindowStateSkip,
    deduplicator_skip_reason,
};
pub(crate) use creation_order::creation_order;
pub(crate) use domain_activation_plan::{
    DomainActivationPlan, PlannedCodec, PlannedCodecWireFormat, PlannedEndpoint,
    PlannedSignalingProtocol,
};
pub(crate) use entity_gate::{
    EntityGateEngagementOrder, EntityGatePlan, entity_pause_relays_for_schedule, gate_boundary,
    ownership_handoff_gate_participants, ownership_handoff_relays, scheduled_impact_coverage,
};
pub(crate) use entity_hold_order::{EntityHoldDrain, EntityHoldOrder, EntityHoldPhase};
#[cfg(test)]
pub(crate) use entrypoint_plan::EntrypointPlanError;
pub(crate) use entrypoint_plan::{
    BranchAckBoundary, EntrypointPlans, InheritedBranchProjection, LoweredConstruction,
    LoweredFilter, PlannedEntryRoute, PlannedRouteParametrization,
};
/// What the decisions layer exposes. Everything else this module and its submodules declare is
/// `pub(in crate::registry)` or narrower, so the control plane reaches the registry only through
/// the names below.
pub(crate) use error::RegistryError;
pub(crate) use execution_revision::{
    CommittedRevision, DynamicExecutionUpdate, EntitySwapExecution, ExecutionDelta, ExecutionNode,
    ExecutionRevision, ExecutionRevisionError, ExecutionUnit, InstalledSchedule,
    NodePartitionTransition, PlannedClusterRevision, PlannedDomainChange,
    inferencer_model_fingerprint,
};
pub(crate) use graph::{ActiveGraph, EdgeKind};
pub(crate) use hostname_transfer::{
    HeldHostname, HostnameTransfers, ServedHostnames, UnfinishedPass, UnfinishedPassQuestion,
};
#[cfg(test)]
pub(crate) use ingestor_plan::IngestorClientSpec;
pub(crate) use ingestor_plan::{
    ClientIngestorPlan, ClientIngestorStartPlan, EndpointIntakeStartPlan, EndpointRequestPlan,
    HttpEndpointIngestorStartPlan, HttpIngestorStartPlan, HttpRequestIngestorStartPlan,
    IngestorConnectorPlan, IngestorInputPlan, IngestorSpec, IngestorStartPlan,
    KafkaIngestorStartPlan, KafkaOffsetPlan, KafkaTopicIngestorStartPlan, MqttIngestorStartPlan,
    MqttTopicIngestorStartPlan, NatsIngestorStartPlan, NatsStreamIngestorStartPlan,
    NatsSubjectIngestorStartPlan, PrometheusIngestorStartPlan, PrometheusQueryIngestorStartPlan,
    PulsarIngestorStartPlan, PulsarTopicIngestorStartPlan, RabbitMqIngestorStartPlan,
    RabbitMqQueueIngestorStartPlan, RedisIngestorStartPlan, RedisPubSubIngestorStartPlan,
    SqsIngestorStartPlan, SqsQueueIngestorStartPlan, SyslogIngestorStartPlan,
    SyslogListenerIngestorStartPlan, TransportInputPlan, WebsocketsConnectionIngestorStartPlan,
    WebsocketsEndpointIngestorStartPlan, WebsocketsIngestorStartPlan, ZeroMqIngestorStartPlan,
    ZeroMqPullIngestorStartPlan,
};
pub(crate) use message_error_plan::{
    ErrorArmActionSpec, ErrorArmSpec, ErrorArmsSite, ErrorArmsSpec, ErrorArmsSpecs,
    MessageErrorCompileSchemas, MessageErrorRouteKey, MessageErrorRouteSpec,
};
pub(crate) use mutation::{PlannedMutations, RegistryMutation};
pub(crate) use node_rules::{
    NodeRuleJudgement, NodeRuleMemberPlan, NodeRulePlan, NodeRuleUnitCounts, ScheduleActivity,
    StandingNodeRules, UnitRuleState,
};
pub(crate) use ownership_fingerprint::{OwnedModels, OwnershipFingerprints};
pub(crate) use partition_topology::{
    KafkaPartitionSourcePlan, PartitionSourcePlan, PartitionSourceSpec, PulsarPartitionSourcePlan,
    decide as decide_partition_topology, source_specs as partition_source_specs,
};
pub(crate) use placement::{
    PlacementEndpointPairPlan, PlacementPlan, PlacementRequireGroupPlan, PlacementRulePlan,
    placement_members,
};
pub(crate) use processor_plan::{
    CorrelationKeyPlan, InferencerMessageInputPlan, InferencerStatePlan, InferencerStatePortPlan,
    ParametrizedProcessorNodeSpec, ParametrizedProcessorOperationSpec,
    ParametrizedProcessorOutputSpec, ParametrizedProcessorOutputsSpec, ParametrizedProcessorSpec,
    ProcessorKeyPlan,
};
#[cfg(any(test, feature = "benchmarks"))]
pub(crate) use processor_plan::{PlannedModel, parametrized_node_specs_from_models};
pub(crate) use publication_rehearsal::{
    CopyChain, CopyPhase, DividedState, PublicationRehearsal, TakenOverState, TakenOverUnit,
    UnitCopy,
};
pub(crate) use rate_limit_plan::{
    IngestorRateLimitPlan, LoweredMeasure, RateLimitCharge, RateLimitClauseIssue,
    RateLimitClausePlan, clause_quota,
};
pub(crate) use record_carriers::RecordCarriers;
pub(crate) use reingestor_plan::{ReingestorInputPlan, ReingestorPlan};
pub(crate) use relocation::{RelocationCoverage, RelocationMemberReason, RelocationUnit};
pub(crate) use resource_plan::{
    GeneratorExecutionPlan, GeneratorRoutePlan, LookupResourcePlan, ResourceExecutionPlans,
    WasmModulePlan, udf_program,
};
pub(crate) use restore_plan::{
    ArchiveToRestore, ExistingState, PlannedDomain, RestorePlan, RestorePlanError,
};
pub(crate) use schedule_delta::ScheduleDelta;
#[cfg(feature = "testing")]
pub use scheduler::SchedulerMode;
pub(crate) use state_left_behind::StateLeftBehind;
pub(crate) use swap_stop_order::{SwapStopOrder, SwapStopStage};
pub(crate) use transaction::{
    PlannedTransaction, PlannedTransactionStep, PlannedTransactionStepKind,
    TransactionPlanningError, TransactionPlanningSnapshot, TransactionScheduleDecision,
};
pub(crate) use view::{
    RefusedDomain, Registry, RegistryRevision, RegistryView, ViewPublication, WindowConfiguration,
};
