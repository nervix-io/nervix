#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "test fixture construction remains outside product execution"
    )
)]
//! Fixtures the runtime's unit tests share.
//!
//! A fixture lives here only when tests in more than one runtime module build the same
//! value: names, schemas, branch keys, WASM envelopes, and the small runtime handles a
//! test needs before it can exercise anything. A fixture used by one module belongs in
//! that module's own test module instead.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use nervix_primitives::{sync::StdArc, unmodeled::sync::OnceLock};

pub(in crate::runtime) const STUPID_CHANNEL_CAPACITY_REMOVE_ME: NonZeroUsize = NonZeroUsize::MIN;

use std::time::Duration;

use ahash::HashMap;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema as ArrowSchema;
use nervix_interconnect::{
    BranchExchangeRefusal, BranchOwnershipAnswer, BranchOwnershipResponse, BranchTableEntryWire,
    BranchTableStanding,
};
use nervix_models::{
    Assignment, AssignmentTarget, AssignmentTargetScope, ClusterNodeIdentity,
    ClusterNodeIncarnation, ClusterNodeName, CreateParametrizer, CreateSchema, DomainConfig,
    DomainName, DomainPace, DomainState, DomainStatus, DomainStop, DomainStopCause,
    DomainStopEnding, ErrorArms, Expression, ExternalPartition, FieldName, FieldReference,
    FieldScope, IngestQuiesceMode, IngestorName, InheritedPartitionOrigin, ModelKind, ModelName,
    NodeParametrization, ParametrizerName, ParseAsType, PartitionEpochNumber, ProcessorOutput,
    ProcessorOutputs, RelayName, ResolvedParametrization, RouteParametrization, SchemaField,
    SchemaFingerprint, SchemaName, Statement, StopEnding, Timestamp,
};
use nervix_primitives::{
    sync::{Arc, watch},
    time::{sleep, timeout},
};
use nervix_vm::window::lower_window_assignments;
use nervix_wasm::{
    WasmAckSidecar, WasmEnvelope, WasmOutputColumnRef, WasmOutputRow, WasmRoutedOutput,
};

use super::{
    branch_work::ViewGeneration,
    wasm_output::{WasmMaterializedOutput, WasmOutputError, WasmOutputValidator},
    wasm_processor::wasm_envelope_from_relay_batch,
    *,
};
use crate::{
    registry::EntrypointPlans,
    runtime_ack::AckSet,
    runtime_schema::{
        RuntimeRecordBatch, RuntimeRow, RuntimeValue, compile_schema, test_runtime_row,
    },
};

/// The start number `sequence` of a unit's part in a partition transition, under one owner run.
pub(super) fn holder_start(sequence: u64) -> nervix_models::HolderStart {
    nervix_models::HolderStart {
        lineage: nervix_models::CheckpointLineage::new(1),
        sequence,
    }
}

/// A processor unit's scheduled handle around `commands` and `task` whose reads nothing takes, for
/// a test of the unit's lifecycle commands alone.
pub(super) fn scheduled_unit_without_reads(
    commands: mpsc::Sender<ProcessorNodeCommand>,
    task: JoinHandle<()>,
) -> ScheduledNodeTask {
    let (reads, _unread) =
        mpsc::channel(crate::runtime::processor_branch_task::PROCESSOR_UNIT_READ_CAPACITY);
    let (held_rows, _unit) = watch::channel(HeldRowOrdering::Continues);
    let (_restore, restore) = watch::channel(UnitRestore::Done);
    ScheduledNodeTask {
        commands,
        reads,
        change_turn: crate::runtime::state_change::ChangeTurn::default(),
        held_rows,
        restore,
        task,
    }
}

/// The held-row ordering of a unit whose key never ends, for a test that dispatches a unit's input
/// without the unit's handle: nothing publishes on it, so a branch reads `Continues` and stops
/// watching.
pub(super) fn continuing_held_rows() -> watch::Receiver<HeldRowOrdering> {
    let (_unit, held_rows) = watch::channel(HeldRowOrdering::Continues);
    held_rows
}

/// A compiled guest of the unparametrized `counting_guest` processor, with what an instance of one
/// of its branches starts from.
pub(super) struct CountingGuest {
    pub(super) compiled: super::WasmCompiledBranchProcessor,
    pub(super) module: super::WasmBranchModule,
    pub(super) limits: nervix_models::WasmProcessorLimits,
    pub(super) init: nervix_wasm::WasmBranchInit,
}

impl CountingGuest {
    /// Compiles a guest whose `nervix_load_state` and `nervix_dump_state` run `load` and `dump`.
    /// Its every other export succeeds without emitting anything. Its memory starts with one page,
    /// and its buffer begins at offset 1024.
    pub(super) async fn compile(
        executor: &nervix_execution::Executor,
        load: &str,
        dump: &str,
    ) -> Self {
        let wat = format!(
            r#"
            (module
                (memory (export "memory") 1)
                (func (export "nervix_buffer_ptr") (result i32) i32.const 1024)
                (func (export "nervix_alloc") (param i32) (result i32) i32.const 1024)
                (func (export "nervix_init") (param i32 i32) (result i32) i32.const 0)
                (func (export "nervix_current_domain_time_nanos") (result i64) i64.const 0)
                (func (export "nervix_process_batch") (param i32 i32) (result i32) i32.const 0)
                (func (export "nervix_on_timeout") (param i64) (result i32) i32.const 0)
                (func (export "nervix_flush") (result i32) i32.const 0)
                (func (export "nervix_read_emit") (result i32) i32.const 0)
                (func (export "nervix_dump_state") (result i32) {dump})
                (func (export "nervix_load_state") (param i32 i32) (result i32) {load})
                (func (export "nervix_reset_state") (result i32) i32.const 0)
                (func (export "nervix_describe_state") (result i32) i32.const 0)
                (func (export "nervix_global_error_ptr") (result i32) i32.const 2048)
                (func (export "nervix_global_error_len") (result i32) i32.const 0)
                (func (export "nervix_clear_global_error") (result i32) i32.const 0)
            )
            "#
        );
        let runtime = nervix_wasm::WasmRuntime::new(nervix_wasm::WasmRuntimeConfig::default())
            .assured("the default WASM runtime configures");
        let compiled = runtime
            .compile_processor(executor, wat)
            .await
            .assured("the fixture module compiles");
        Self {
            compiled: super::WasmCompiledBranchProcessor {
                compiled: Arc::new(compiled),
            },
            module: super::WasmBranchModule {
                processor: named("counting_guest"),
                branch: None,
                resource: nervix_models::ResourceId::new(
                    named("events"),
                    named("counting_guest"),
                    1,
                ),
                file: "guest.wasm".to_string(),
            },
            limits: nervix_models::WasmProcessorLimits {
                max_fuel: nonzero_ext::nonzero!(1_000_000u64),
                max_memory_bytes: nonzero_ext::nonzero!(16_777_216u64),
                max_table_elements: 0,
            },
            init: nervix_wasm::WasmBranchInit {
                domain_name: "events".to_string(),
                domain_type: "runtime".to_string(),
                branch_key: None,
                input_schema: nervix_wasm::WasmProcessorSchema {
                    name: "counts".to_string(),
                    fields: Vec::new(),
                },
                output_schemas: Vec::new(),
            },
        }
    }

    /// An instance that starts without a saved state and takes its memory from `executor`.
    pub(super) async fn instance(
        &self,
        executor: &nervix_execution::Executor,
    ) -> super::WasmLiveInstance {
        self.compiled
            .instantiate_branch(
                executor,
                self.module.clone(),
                self.limits,
                self.init.clone(),
                Timestamp::from_unix_nanos(0),
                None,
            )
            .await
            .assured("a guest whose exports succeed starts")
    }
}

/// Duration text `humantime` panicked on instead of refusing: spans that add up to the last second
/// a duration holds, and fractions of exactly one more second.
pub(super) const TOO_LONG_DURATION_TEXT: &str = "18446744073709551615s 1000000000ns";

/// A runtime with the host's resolver installed, as every node's runtime has one.
pub(super) async fn runtime_with_dns() -> Runtime {
    let dns = nervix_dns::DnsResolver::load(
        nervix_dns::DnsConfiguration::system(),
        nervix_dns::DnsSettings::default(),
    )
    .await
    .expect("the host's resolver configuration should load");
    let environment = RuntimeEnvironment {
        dns: Some(dns),
        ..RuntimeEnvironment::transient(nervix_execution::Executor::default())
    };
    Runtime::with_environment(environment, RuntimeSettings::default())
        .expect("a runtime without persistence builds")
}

pub(super) fn named<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str>,
    for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    N::try_from(raw).expect("valid name")
}

pub(super) fn row_value(row: &RuntimeRow, field: &str) -> Option<RuntimeValue> {
    row.value(field).expect("Arrow row value must be readable")
}

pub(super) fn batch_value(batch: &RuntimeRecordBatch, field: &str) -> Option<RuntimeValue> {
    assert_eq!(batch.batch().num_rows(), 1, "expected one Arrow row");
    batch
        .value(0, field)
        .expect("Arrow batch value must be readable")
}

pub(super) fn vm_input_from_test_rows(
    rows: &[RuntimeRow],
    schema: &StdArc<ArrowSchema>,
) -> Result<super::VmTypedBatch, String> {
    let batches = rows
        .iter()
        .map(RuntimeRow::one_row_batch)
        .collect::<Vec<_>>();
    let carrier = RuntimeRecordBatch::concat(&batches.iter().collect::<Vec<_>>())
        .map_err(|error| error.to_string())?;
    let keys = vec![None; rows.len()];
    let side_inputs = HashMap::default();
    let lookup_columns = HashMap::default();
    super::project_vm_input_batch(
        schema,
        &super::VmInputProjectionSources {
            carrier: &carrier,
            namespace_batches: &[],
            strict_namespaces: &[],
            keys: &keys,
            side_inputs: &side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: None,
        },
        None,
    )
    .map_err(|error| error.to_string())
}

/// The input `schema`'s program reads from `rows`, each the values of `input`'s fields in their
/// declaration order, `None` for a null, built as one batch of `input` with its declared types, so
/// a row may hold an empty list.
pub(super) fn vm_input_from_schema_rows(
    input: &super::CompiledSchema,
    rows: &[Vec<Option<RuntimeValue>>],
    schema: &StdArc<ArrowSchema>,
) -> Result<super::VmTypedBatch, String> {
    let mut builder = input.batch_builder(rows.len());
    for row in rows {
        for value in row {
            builder
                .append(value.as_ref())
                .map_err(|error| format!("{error:#}"))?;
        }
        builder.finish_row().map_err(|error| format!("{error:#}"))?;
    }
    let carrier = builder.finish().map_err(|error| format!("{error:#}"))?;
    let keys = vec![None; rows.len()];
    let side_inputs = HashMap::default();
    let lookup_columns = HashMap::default();
    super::project_vm_input_batch(
        schema,
        &super::VmInputProjectionSources {
            carrier: &carrier,
            namespace_batches: &[],
            strict_namespaces: &[],
            keys: &keys,
            side_inputs: &side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: None,
        },
        None,
    )
    .map_err(|error| error.to_string())
}

/// The headers of one test message, standing in for a connector's borrowed message.
pub(super) struct TestIngestHeaders<'a>(pub(super) &'a [(&'a str, &'a str)]);

impl nervix_connector::IngestMessageHeaders for TestIngestHeaders<'_> {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        for (name, value) in self.0 {
            visit(name, value);
        }
    }
}

/// Builds one group's ingest metadata through the group builders, as the runtime does.
pub(super) fn ingest_metadata_for_test(
    projection: Arc<super::IngestMetadataProjection>,
    rows: &[nervix_connector::IngestMetadataRow<'_>],
) -> super::IngestFilterMapMetadata {
    let mut builders = super::IngestMetadataBuilders::new(projection, rows.len());
    for row in rows {
        builders
            .append(row, None)
            .expect("test metadata row must hand over the values its declaration names");
    }
    builders.finish().expect("test metadata must build")
}

/// The projection that reads every field `declared` names, as an ingestor whose programs read all
/// of its metadata would.
pub(super) fn reading_all_metadata(
    declared: nervix_models::IngestorMetadataDeclaration,
) -> Arc<super::IngestMetadataProjection> {
    super::IngestMetadataProjection::reading(
        declared,
        declared.fields().iter().map(|field| field.name()),
    )
    .expect("every declared field is readable")
}

pub(super) async fn execute_filter_map_for_test(
    program: &super::CompiledProgramWithMaterializedInterest,
    record: RuntimeRow,
    branch_key: Option<&BranchKey>,
    metadata: Option<&super::IngestFilterMapMetadata>,
    now: Timestamp,
) -> Result<Option<RuntimeRow>, String> {
    let outcome = super::filter_map::execute_filter_map_on_record(
        program,
        record,
        branch_key,
        metadata,
        &HashMap::default(),
        now,
    )
    .await
    .map_err(|error| format!("{error:#}"))?;
    match outcome {
        super::SingleRecordFilterMapOutcome::Filtered => Ok(None),
        super::SingleRecordFilterMapOutcome::Output(record) => Ok(Some(record)),
        super::SingleRecordFilterMapOutcome::MessageError { error, .. } => {
            Err(format!("FILTER-MAP message error: {}", error.message))
        }
    }
}

pub(super) fn expression(raw: &str) -> nervix_models::Expression {
    nervix_plexus::parse_expression(raw).expect("valid semantic expression")
}

pub(super) fn construction(raw: &str) -> nervix_models::RouteConstruction {
    nervix_plexus::parse_route_construction(raw).expect("valid route construction")
}

pub(super) fn window_outputs(relay: &str, set: &str) -> ProcessorOutputs {
    ProcessorOutputs::new(vec![ProcessorOutput {
        relay: named(relay),
        construction: construction(set),
        flush_policy: None,
        error_arms: ErrorArms::NONE,
        parametrization: None,
    }])
}

pub(super) fn with_inherit_all(mut outputs: ProcessorOutputs) -> ProcessorOutputs {
    for output in &mut outputs.routes {
        output.construction.inherit = Some(nervix_models::Inheritance::All);
    }
    outputs
}

/// The window program of `set`, whose `SUM` and `AVG` calls take their result types from the
/// fields of `output` they fill.
pub(super) fn window_aggregate(
    set: &str,
    output: &arrow_schema::Schema,
) -> nervix_vm::window::WindowAggregateProgram {
    lower_window_assignments(&construction(set), output)
        .expect("window route construction should lower")
        .inner
}

pub(super) fn compile_window_aggregate_for_test(
    aggregate: &nervix_vm::window::WindowAggregateProgram,
    input_type: ParseAsType,
    output_schema: &super::CompiledSchema,
) -> super::CompiledWindowAggregateProgram {
    let input_relay = named::<RelayName>("events");
    let output_relay = named::<RelayName>("summary");
    let input_schema = compile_schema(&CreateSchema {
        labels: Default::default(),
        name: SchemaName::from(&ModelName::from(&input_relay)),
        fields: vec![SchemaField {
            name: named("latency"),
            ty: input_type,
            optional: false,
            sensitive: false,
        }],
    });
    let mut relay_schemas = HashMap::default();
    relay_schemas.insert(input_relay.clone(), Arc::new(input_schema));
    relay_schemas.insert(output_relay.clone(), Arc::new(output_schema.clone()));

    super::CompiledWindowAggregateProgram::compile(
        aggregate,
        &[input_relay],
        &output_relay,
        &relay_schemas,
        None,
        nervix_vm::CompileOptions::default(),
    )
    .expect("window aggregate should compile")
}

/// The accumulator plan of a single-route window over an `events` relay whose `latency` field
/// has `input_type`, writing `output_fields`.
pub(super) fn window_plan(
    set: &str,
    input_type: ParseAsType,
    output_fields: &[(&str, ParseAsType)],
) -> super::WindowAccumulatorPlan {
    let output = test_schema(output_fields);
    let aggregate = window_aggregate(set, &output.arrow_schema());
    let compiled = compile_window_aggregate_for_test(&aggregate, input_type, &output);
    super::WindowAccumulatorPlan::new([&compiled.route], None, None)
}

pub(super) fn branch_key(
    fields: impl IntoIterator<Item = (FieldName, RuntimeValue)>,
) -> Option<BranchKey> {
    BranchKey::from_fields(fields)
        .expect("test branch key must be non-empty")
        .into()
}

pub(super) fn string_branch_key(field: &str, value: &str) -> Option<BranchKey> {
    branch_key([(named(field), RuntimeValue::String(value.to_string()))])
}

/// A living branch of `tenant` with nothing in motion on this node.
pub(super) fn counted_branch(tenant: &str) -> BranchWork {
    let clock = DomainClockLifecycle::new(named("default"));
    clock.install_held(Timestamp::from_unix_nanos(1));
    let key = string_branch_key("tenant", tenant).expect("one string field forms a branch key");
    BranchWork::new(key, 7, ViewGeneration(1), clock)
}

/// The branch of tenant `name` as a record names it in `epoch` that came from the external
/// partition `partition`, which a parametrizer that inherits its partitions keeps in the unit of
/// the same number.
pub(super) fn inherited_tenant_key(
    name: &str,
    partition: u32,
    epoch: PartitionEpochNumber,
) -> BranchKey {
    BranchKey::from_inherited_fields(
        [(named("tenant"), RuntimeValue::String(name.to_string()))],
        InheritedPartitionOrigin {
            partition: ExternalPartition::new(partition),
            epoch,
            unit: Unit::partition(partition),
        },
    )
    .expect("one field forms a branch key")
}

pub(super) fn u32_branch_key(field: &str, value: u32) -> Option<BranchKey> {
    branch_key([(named(field), RuntimeValue::U32(value))])
}

/// A branch lifecycle checkpoint at `lsm` naming `branches`.
pub(super) fn branch_lifecycle_snapshot(
    lsm: u64,
    branches: &[Option<BranchKey>],
) -> PersistedRuntimeStateEntry {
    let mut entries = Vec::new();
    for key in branches {
        entries.push(BranchSnapshotEntry {
            key: key.clone(),
            last_ingestion: Timestamp::from_unix_nanos(1),
            incarnation: 1,
        });
    }
    PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm,
        payload: encode_branch_lru_snapshot(&entries)
            .expect("a current branch lifecycle checkpoint encodes"),
    }
}

pub(super) fn key_label(key: &Option<BranchKey>) -> &str {
    key.as_ref().expect("test branch key must exist").as_str()
}

pub(super) fn domain(raw: &str) -> DomainName {
    DomainName::parse(raw).expect("valid domain")
}

pub(super) const TWO_ITEM_TEST_CHANNEL_CAPACITY: usize = 2;

pub(super) fn nonzero_capacity(capacity: usize) -> NonZeroUsize {
    NonZeroUsize::new(capacity).expect("test relay capacity must be nonzero")
}

pub(super) fn parametrized_by(relay: &str, fields: &[&str]) -> RouteParametrization {
    if fields.is_empty() {
        RouteParametrization::Unparametrized
    } else {
        RouteParametrization::ParametrizedBy {
            parametrizer: named(&format!("by_{relay}")),
            assignments: branch_mappings(fields),
        }
    }
}

pub(super) fn processor_parametrized_by(relay: &str, fields: &[&str]) -> NodeParametrization {
    if fields.is_empty() {
        NodeParametrization::unparametrized()
    } else {
        NodeParametrization::parametrized_by(named(&format!("by_{relay}")))
    }
}

pub(super) fn branch_mappings(fields: &[&str]) -> Vec<Assignment> {
    fields
        .iter()
        .map(|field| Assignment {
            target: AssignmentTarget {
                scope: AssignmentTargetScope::Bare,
                field: named(field),
            },
            value: Expression::Field(FieldReference::scoped(FieldScope::Message, named(field))),
        })
        .collect()
}

/// The domain revision that schedules the parametrizer `test_branch` and its key schema, as a
/// node resolves a computed key's partition through it.
pub(super) fn tenant_parametrizer_schedule() -> Vec<NodeSchedule> {
    vec![
        scheduled_model(nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named("test_branch_schema"),
            fields: vec![nervix_models::SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        })),
        scheduled_model(nervix_models::Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: named("test_branch"),
            schema: named("test_branch_schema"),
            ttl: "5m".to_string(),
            partitions: nervix_models::ParametrizerPartitions::ONE,
            max_branches: nonzero_ext::nonzero!(1024u64),
        })),
    ]
}

pub(super) fn parametrizer_model(schema: &str, relay: &str, _fields: &[&str]) -> PlannedModel {
    let parametrizer = named::<ParametrizerName>(&format!("by_{relay}"));
    PlannedModel {
        kind: ModelKind::Parametrizer,
        identifier: ModelName::from(&parametrizer.clone()),
        model: nervix_models::Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: parametrizer,
            schema: named(schema),
            ttl: "5m".to_string(),
            partitions: nervix_models::ParametrizerPartitions::ONE,
            max_branches: nonzero_ext::nonzero!(1024u64),
        }),
    }
}

pub(super) fn test_relay_boundary_services() -> Arc<super::RelayBoundaryServices> {
    Arc::new(super::RelayBoundaryServices::new(
        super::RelayBoundaryFanout::direct_with_capacity(STUPID_CHANNEL_CAPACITY_REMOVE_ME),
        0,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ))
}

/// Attaches `runtime` to a cluster of one node on loopback, named `node_id`, the way a starting
/// node attaches to the cluster it joined. The runtime then learns its identity and incarnation
/// from a real transport and cluster handle, and the incarnation that cluster announced is
/// returned for the requests a test builds on the node's behalf.
pub(super) async fn attach_loopback_cluster(
    runtime: &super::Runtime,
    node_id: &ClusterNodeName,
) -> ClusterNodeIncarnation {
    let interconnect = crate::application::test_fixtures::test_interconnect("test", node_id).await;
    attach_loopback_cluster_over(runtime, node_id, interconnect).await
}

/// [`attach_loopback_cluster`] over `interconnect`, a transport bound under the node's name whose
/// test keeps what it receives.
pub(super) async fn attach_loopback_cluster_over(
    runtime: &super::Runtime,
    node_id: &ClusterNodeName,
    interconnect: Transport,
) -> ClusterNodeIncarnation {
    join_loopback_cluster(runtime, node_id, interconnect, None).await
}

/// Attaches `runtime` to a cluster as [`attach_loopback_cluster_over`] does, and has the node join
/// the member that listens on `seed`, if there is one.
pub(super) async fn join_loopback_cluster(
    runtime: &super::Runtime,
    node_id: &ClusterNodeName,
    interconnect: Transport,
    seed: Option<&Transport>,
) -> ClusterNodeIncarnation {
    // Nothing serves gRPC or the web console in a runtime test. Gossip only announces these
    // addresses, so they name the interconnect listener.
    let interconnect_addr = interconnect.local_addr();
    let cluster = crate::cluster::start_cluster(crate::cluster::ClusterSettings {
        cluster_id: "test".to_string(),
        node_id: node_id.clone(),
        grpc_listen_addr: interconnect_addr,
        client_advertise_url: crate::application::test_fixtures::test_service_url(
            interconnect_addr,
        ),
        console_advertise_url: crate::application::test_fixtures::test_service_url(
            interconnect_addr,
        ),
        interconnect_advertise_addr: interconnect_addr.into(),
        bootstrap_host: seed.map(|seed| seed.local_addr().to_string()),
        recovered_members: Default::default(),
        interconnect: interconnect.clone(),
        membership: crate::cluster::MembershipSettings::default(),
        session_notice_capacity: nervix_models::SessionCapabilities::default().notice_capacity(),
        prerequisites: interconnect.local_prerequisites(),
        fault_injection: Default::default(),
    })
    .await
    .expect("a node of a loopback cluster should start");
    let incarnation = cluster.local_incarnation();
    runtime.attach_remote_dispatcher(Arc::new(cluster), interconnect);
    incarnation
}

/// Makes each of two loopback transports dial the other, as membership does for the nodes of one
/// cluster.
pub(super) fn connect_transports(first: &Transport, second: &Transport) {
    for (dialing, dialled) in [(first, second), (second, first)] {
        dialing.register_outbound_target(
            dialled.node_id().clone(),
            nervix_models::NodeEndpoint::from(dialled.local_addr()),
        );
    }
}

/// What a materialized relay offers its replicas, read in the place of the announcer that would send
/// it to them. While this holds the relay's announcement, an offer joins it instead of starting an
/// announcer, so a test sees each offer as soon as it is made.
pub(super) struct RelayOffers {
    read: MaterializedRelayStateRead,
    announcer: Announcer,
    replicas: BTreeSet<ClusterNodeName>,
}

impl RelayOffers {
    /// Reads the offers made from here on of the state `read` reads.
    pub(super) fn of(read: &MaterializedRelayStateRead) -> Self {
        let mut offers = Self {
            read: read.clone(),
            announcer: Self::announcer(read),
            replicas: BTreeSet::from([named("node-2")]),
        };
        // What came before, the revision this reader itself began with included, is not reported.
        offers.newest();
        offers
    }

    /// Takes the relay's announcement, for revision 0, which no replica lacks.
    fn announcer(read: &MaterializedRelayStateRead) -> Announcer {
        read.replication()
            .offer(0)
            .assured("no other announcer of the relay runs beside this reader")
    }

    /// The newest revision offered since this was last asked, or `None` when nothing newer was.
    pub(super) fn newest(&mut self) -> Option<u64> {
        let mut newest = None;
        while let AnnouncerStep::Offer { revision, .. } = self.announcer.next(&self.replicas) {
            newest = Some(revision);
        }
        // An announcement ends once nobody is left to offer it to.
        self.announcer = Self::announcer(&self.read);
        newest
    }
}

/// The owner of a partition on another node, which takes every question about its branches and
/// answers none, as an owner does that is itself held up while its connection stays alive. It
/// answers the questions for its table once a test gives it one, and refuses every question once
/// its node lost its graphs.
pub(super) struct SilentOwner {
    pub(super) node: ClusterNodeName,
    /// The transport of the node beside the owner, which hears of the owner's departure.
    local: Transport,
    /// Kept so that the owner's listener stays up for as long as the test runs.
    _transport: Transport,
    asked: watch::Receiver<bool>,
    /// The whole table, as every question for it is answered.
    table: watch::Sender<Option<BranchOwnershipAnswer>>,
    /// Whether the owner's node lost its graphs, so that it answers after all: with nothing.
    without_graphs: watch::Sender<bool>,
}

impl SilentOwner {
    /// Attaches `runtime` to a cluster as `node-1`, whose peer `node-2` is a silent owner.
    pub(super) async fn beside(runtime: &Runtime) -> Self {
        let authority = crate::application::test_fixtures::TestCertificateAuthority::generate();
        let local_node = named::<ClusterNodeName>("node-1");
        let node = named::<ClusterNodeName>("node-2");
        let transport = authority.interconnect("test", &node).await;
        let (asking, asked) = watch::channel(false);
        let asking_for_table = asking.clone();
        let (without_graphs, runs_no_graph) = watch::channel(false);
        let has_no_table = runs_no_graph.clone();
        transport
            .register_handler::<nervix_interconnect::BranchOwnershipRequest, _, _>(
                move |_context, _request| {
                    asking.send_replace(true);
                    let mut runs_no_graph = runs_no_graph.clone();
                    async move {
                        runs_no_graph
                            .wait_for(|runs_no_graph| *runs_no_graph)
                            .await
                            .assured("the owner lives as long as the test asks it");
                        nervix_interconnect::BranchOwnershipResponse {
                            result: Err(nervix_interconnect::BranchExchangeRefusal::RunsNoGraph),
                        }
                    }
                },
            )
            .expect("the owner registers its handler for decisions once");
        let (table, answers) = watch::channel(None::<BranchOwnershipAnswer>);
        transport
            .register_handler::<nervix_interconnect::BranchTablePageRequest, _, _>(
                move |_context, _request| {
                    asking_for_table.send_replace(true);
                    let mut answers = answers.clone();
                    let mut has_no_table = has_no_table.clone();
                    async move {
                        let answer = nervix_primitives::select! {
                            biased;
                            lost = has_no_table.wait_for(|lost| *lost) => match lost {
                                Ok(_) => Some(Err(BranchExchangeRefusal::RunsNoGraph)),
                                Err(_) => None,
                            },
                            table = answers.wait_for(Option::is_some) => match table {
                                Ok(table) => table.clone().map(Ok),
                                Err(_) => None,
                            },
                        };
                        match answer {
                            Some(result) => BranchOwnershipResponse { result },
                            // The test ended before the owner had an answer.
                            None => std::future::pending().await,
                        }
                    }
                },
            )
            .expect("the owner registers its handler for its table once");
        let local = authority.interconnect("test", &local_node).await;
        local.register_outbound_target(node.clone(), transport.local_addr().into());
        attach_loopback_cluster_over(runtime, &local_node, local.clone()).await;
        Self {
            node,
            local,
            _transport: transport,
            asked,
            table,
            without_graphs,
        }
    }

    /// Has the owner answer every question for its table from now on, the ones it has taken already
    /// included: its table is at `version` and holds `branches`.
    pub(super) fn answer_with(
        &self,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let mut entries = Vec::new();
        for (key, incarnation) in branches {
            entries.push(BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                standing: BranchTableStanding::Living,
            });
        }
        let total = u64::try_from(entries.len()).expect("a test table has few branches");
        self.table.send_replace(Some(BranchOwnershipAnswer::Table {
            version,
            total,
            entries,
        }));
    }

    /// From now on the owner's node runs no graph, as one that restarted and could not build the
    /// committed ones, and says so to everybody who asks or has asked.
    pub(super) fn lose_graphs(&self) {
        self.without_graphs.send_replace(true);
    }

    /// Waits until this owner was asked about a branch.
    pub(super) async fn until_asked(&mut self) {
        timeout(Duration::from_secs(30), self.asked.wait_for(|asked| *asked))
            .await
            .expect("the partition's owner is asked about a branch")
            .expect("the owner keeps its handler");
    }

    /// Takes the owner's node out of the membership of the node beside it, as a node that died or
    /// left is taken out, so that no question to the owner is answered any more.
    pub(super) fn leave(&self) {
        self.local
            .replace_live_nodes(&std::collections::BTreeSet::from([self
                .local
                .node_id()
                .clone()]));
    }
}

/// A planned move of a partition whose owner is on this node, from the copy of the owner's registry
/// on. The owner rests until the move ends.
pub(super) struct RestingOwner {
    runtime: Runtime,
    domain: DomainName,
    /// What the move holds: the partition's unit alone.
    targets: EntityGateTargets,
    coordination: CoordinationIdentity,
}

impl RestingOwner {
    /// Holds the only partition of `parametrizer` and copies its owner's registry, as the leader of
    /// the move asks this node to.
    pub(super) async fn copied_from(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
    ) -> Self {
        let partition = NodeRef::new(ModelKind::Parametrizer, ModelName::from(parametrizer));
        let targets =
            EntityGateTargets::Units(vec![NodeUnitRef::new(partition.clone(), Unit::SINGLE)]);
        let coordination = CoordinationIdentity::new(named("node-1"), 1, 1);
        let held = runtime.freeze_drained_ownership_handoff(&coordination, domain, &[], &targets);
        assert!(
            held.is_drained(),
            "no relay feeds a parametrizer, so its hold has nothing to wait for"
        );
        runtime
            .copy_parametrizer_partition_for_move(&coordination, domain, &partition, Unit::SINGLE)
            .await
            .expect("the move holds the partition it copies");
        Self {
            runtime: runtime.clone(),
            domain: domain.clone(),
            targets,
            coordination,
        }
    }

    /// Whether a question on this node watches for the end of the move.
    pub(super) fn is_waited_for(&self) -> bool {
        self.runtime
            .inner
            .handoff_releases
            .is_awaited(nervix_interconnect::HandoffRelease::ServicesChanged)
    }

    /// Waits until a question on this node watches for the end of the move.
    pub(super) async fn until_waited_for(&self) {
        timeout(Duration::from_secs(30), async {
            while !self.is_waited_for() {
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("a question meets the owner that rests");
    }

    /// Ends the move without another owner, as this node does once the move is given up.
    pub(super) fn give_up(self) {
        let node = &self.runtime.inner;
        Runtime::lift_ownership_freeze(
            &node.frozen_ownership_handoff_entities,
            &node.handoff_releases,
            &self.domain,
            &self.targets,
            &self.coordination,
        );
    }
}

pub(super) fn test_ingestor_quiesce_control(
    runtime: &super::Runtime,
    domain: &DomainName,
    ingestor: &IngestorName,
    mode: IngestQuiesceMode,
) -> Arc<super::IngestorQuiesceControl> {
    let metric_labels = runtime.inner.metrics.register_ingestor_quiesce(
        domain,
        ingestor,
        Unit::SINGLE,
        None,
        nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
    );
    Arc::new(super::IngestorQuiesceControl::new(
        mode,
        runtime.inner.metrics.clone(),
        metric_labels,
    ))
}

pub(super) fn paced_domain_state(raw: &str) -> DomainState {
    DomainState {
        labels: nervix_models::EntityLabels::default(),
        id: domain(raw),
        config: DomainConfig {
            pace: DomainPace::Paced {
                period: "1s"
                    .parse()
                    .assured("one second is a positive fixture cadence"),
                skew: "250ms"
                    .parse()
                    .assured("250 milliseconds fits the fixture skew representation"),
            },
        },
        status: DomainStatus::Running,
        start_version: 0,
        last_start: nervix_models::DomainStartPoint::Resume,
        clock: None,
        stop: None,
    }
}

pub(super) fn unpaced_domain_state(raw: &str) -> DomainState {
    DomainState {
        labels: nervix_models::EntityLabels::default(),
        id: domain(raw),
        config: DomainConfig {
            pace: DomainPace::Unpaced,
        },
        status: DomainStatus::Running,
        start_version: 0,
        last_start: nervix_models::DomainStartPoint::Resume,
        clock: None,
        stop: None,
    }
}

pub(super) fn install_unpaced_test_domain(runtime: &super::Runtime, domain: &DomainName) {
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    runtime.inner.domain_routings.insert(
        domain.clone(),
        StdArc::new(ArcSwap::from_pointee(DomainRoutingSnapshot::default())),
    );
}

/// Applies the committed `revision`, in which `domain` has `status`, as the node does when a change,
/// a backup or an operator brings the domain to rest or has it go on.
#[cfg(feature = "shuttle")]
pub(super) fn apply_test_domain_status(
    runtime: &super::Runtime,
    domain: &DomainName,
    status: DomainStatus,
    revision: u64,
) {
    install_test_domain_status(runtime, domain, status);
    runtime.record_applied_runtime_revision(revision, []);
}

/// The freeze the holder of a planned move puts on a unit that holds no work, while it captures the
/// unit's state for the next owner.
pub(super) struct TestUnitFreeze {
    state: Arc<OwnershipHandoffFreezeState>,
    holder: nervix_models::CoordinationIdentity,
}

impl TestUnitFreeze {
    pub(super) fn of(runtime: &super::Runtime, unit: DomainNodeUnitRef) -> Self {
        let state = runtime
            .inner
            .frozen_ownership_handoff_entities
            .entry(unit)
            .or_default()
            .clone();
        let holder = nervix_models::CoordinationIdentity::new(named("coordinator"), 1, 1);
        state.insert(holder.clone());
        Self { state, holder }
    }

    /// Lifts the freeze, as the end of the move does whether it completed or was called off.
    pub(super) fn lift(self) {
        self.state.remove(&self.holder);
    }
}

/// End `domain` as the stop that ended as `ending` does, while this node still owes the report of
/// what its teardown cut, so whatever tears the domain down next does so as that stop asks.
pub(super) fn end_test_domain_stop(
    runtime: &super::Runtime,
    domain: &DomainName,
    ending: StopEnding,
) {
    let ended = DomainStopEnding {
        cause: DomainStopCause::Operator,
        ending,
        resolved: Vec::new(),
        report: None,
    };
    let state = DomainState {
        status: DomainStatus::Stopped,
        stop: Some(DomainStop::Ended(ended)),
        ..unpaced_domain_state(domain.as_str())
    };
    runtime.sync_domains(&BTreeMap::from([(domain.clone(), state)]));
}

/// Installs that the unpaced `domain` is now `status`, as this node does when a backup pauses the
/// domain and when the pause ends.
pub(super) fn install_test_domain_status(
    runtime: &super::Runtime,
    domain: &DomainName,
    status: DomainStatus,
) {
    let mut state = unpaced_domain_state(domain.as_str());
    state.status = status;
    runtime.sync_domains(&BTreeMap::from([(domain.clone(), state)]));
}

/// Publish the routing of `domain` with the boundary services of `relays`, as a schedule that runs
/// those relays on this node does.
pub(super) fn publish_test_relay_routing(
    runtime: &super::Runtime,
    domain: &DomainName,
    relays: impl IntoIterator<Item = (RelayName, Arc<super::RelayBoundaryServices>)>,
) {
    let relay_services = relays.into_iter().collect();
    runtime.inner.domain_routings.insert(
        domain.clone(),
        StdArc::new(ArcSwap::from_pointee(DomainRoutingSnapshot {
            relay_services,
            ..DomainRoutingSnapshot::default()
        })),
    );
}

/// Publish the runtime-state identity of the `kind` node `identifier` in `domain`, as a committed
/// schedule carrying that node does, so its schema-bound state can be placed. A WASM processor also
/// gets the first guest-state generation of every branch.
pub(super) fn publish_state_identity(
    runtime: &super::Runtime,
    domain: &DomainName,
    kind: ModelKind,
    identifier: impl Into<ModelName>,
) {
    let node = nervix_models::DomainNodeRef::node_in(domain.clone(), kind, identifier.into());
    publish_unit_state_identity(runtime, DomainNodeUnitRef::single(node));
}

/// The same for `unit`, one of the units its node runs as.
pub(super) fn publish_unit_state_identity(runtime: &super::Runtime, unit: DomainNodeUnitRef) {
    let mut wasm_state_generations = None;
    if unit.entity.kind() == ModelKind::WasmProcessor {
        wasm_state_generations = Some(nervix_models::WasmStateGenerations::first());
    }
    runtime.publish_unit_state_assignment(
        unit,
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: super::ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                wasm_state_generations,
            },
            checkpoint_owners: None,
        },
    );
}

/// Commits `interval` as the cluster's `REMOTE_ACK_ALIVE_INTERVAL` on `runtime`, through the same
/// installation a committed `ALTER CLUSTER SET` reaches.
pub(super) fn commit_remote_ack_alive_interval(runtime: &super::Runtime, interval: Duration) {
    let committed = nervix_models::ClusterParameterValues::default()
        .changed(
            &nervix_models::ClusterParameterUpdates::try_from(vec![
                nervix_models::ClusterParameterChange::RemoteAckAliveInterval(interval),
            ])
            .assured("one assignment is a complete cluster parameter update"),
        )
        .assured("the fixture interval keeps the default silence bound above two report windows");
    runtime.install_cluster_parameters(committed);
}

pub(super) fn test_domain_clock_authority() -> nervix_models::DomainClockAuthority {
    nervix_models::DomainClockAuthority::assigned(
        nervix_models::DomainClockAuthorityRevision::INITIAL,
        nervix_models::ClusterNodeIdentity::new(
            nervix_models::ClusterNodeName::parse("test-clock-authority")
                .expect("the fixture authority name is valid"),
            nervix_models::ClusterNodeIncarnation::new(1),
        ),
    )
}

pub(super) fn test_domain_clock(domain: &DomainName) -> super::DomainClock {
    let lifecycle = super::DomainClockLifecycle::new(domain.clone());
    lifecycle.synchronize(
        &unpaced_domain_state(domain.as_str()),
        &test_domain_clock_authority(),
    );
    lifecycle
        .bind()
        .expect("the fixture installs an unpaced domain clock")
}

pub(super) fn test_key_declaration(schema: &str, body: &str) -> nervix_models::ProcessorKey {
    let construction = construction(body);
    nervix_models::ProcessorKey {
        schema: named(schema),
        inherit: construction.inherit,
        assignments: construction.assignments,
    }
}

pub(super) fn test_key_plan(
    body: &str,
    fields: &[OptionalTestField],
) -> crate::registry::ProcessorKeyPlan {
    let declaration = test_key_declaration("test_key", body);
    let schema = nervix_models::SchemaDefinition {
        name: declaration.schema.clone(),
        fields: fields
            .iter()
            .map(|field| SchemaField {
                name: named(field.name),
                ty: field.ty.clone(),
                optional: field.optional,
                sensitive: false,
            })
            .collect(),
    };
    crate::registry::ProcessorKeyPlan {
        declaration,
        schema: Arc::new(schema),
    }
}

pub(super) fn test_inherited_key_plan(
    field: &'static str,
    ty: ParseAsType,
) -> crate::registry::ProcessorKeyPlan {
    test_key_plan(
        &format!("INHERIT {field}"),
        &[OptionalTestField {
            name: field,
            ty,
            optional: false,
        }],
    )
}

pub(super) fn test_schema(fields: &[(&str, ParseAsType)]) -> Arc<super::CompiledSchema> {
    Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("test_schema"),
        fields: fields
            .iter()
            .map(|(name, ty)| nervix_models::SchemaField {
                name: named(name),
                ty: ty.clone(),
                optional: false,
                sensitive: false,
            })
            .collect(),
    }))
}

pub(super) fn test_parametrization(fields: &[(&str, ParseAsType)]) -> ResolvedParametrization {
    test_named_parametrization("test_branch", fields)
}

/// The definition an unparametrized relay of `fields` declares to its session subscribers.
pub(super) fn unparametrized_subscription_definition(
    fields: &[(&str, ParseAsType)],
) -> RelaySubscriptionDefinition {
    RelaySubscriptionDefinition::new(
        test_schema(fields),
        ResolvedParametrization::unparametrized(),
    )
}

pub(super) fn test_named_parametrization(
    branch: &str,
    fields: &[(&str, ParseAsType)],
) -> ResolvedParametrization {
    ResolvedParametrization::parametrized(
        named(branch),
        CreateSchema {
            labels: Default::default(),
            name: named("test_branch_schema"),
            fields: fields
                .iter()
                .map(|(name, ty)| SchemaField {
                    name: named(name),
                    ty: ty.clone(),
                    optional: false,
                    sensitive: false,
                })
                .collect(),
        },
        nervix_models::ResolvedParametrizerPartitions::ONE,
    )
}

/// One compiled single-route window processor state, driven the way its branch task drives it.
pub(super) struct TestWindow {
    pub(super) executor: Executor,
    pub(super) plan: WindowAccumulatorPlan,
    pub(super) compiled: CompiledWindowAggregateProgram,
    pub(super) input_schema: Arc<CompiledSchema>,
    pub(super) output_schema: Arc<CompiledSchema>,
    pub(super) state: WindowProcessorState,
}

impl TestWindow {
    pub(super) fn new(
        set: &str,
        input: &[OptionalTestField],
        output: &[OptionalTestField],
    ) -> Self {
        Self::with_message_width(set, input, output, None)
    }

    /// Compile with the count-only width supplied by the production window plan.
    pub(super) fn with_message_width(
        set: &str,
        input: &[OptionalTestField],
        output: &[OptionalTestField],
        window_message_width: Option<std::num::NonZeroU64>,
    ) -> Self {
        Self::with_settings(
            set,
            input,
            output,
            window_message_width,
            nervix_vm::VmSettings::default(),
        )
    }

    pub(super) fn with_settings(
        set: &str,
        input: &[OptionalTestField],
        output: &[OptionalTestField],
        window_message_width: Option<std::num::NonZeroU64>,
        settings: nervix_vm::VmSettings,
    ) -> Self {
        let input_schema = test_optional_schema(input);
        let output_schema = test_optional_schema(output);
        let input_relay = named::<RelayName>("events");
        let output_relay = named::<RelayName>("summary");
        let relay_schemas = HashMap::from_iter([
            (input_relay.clone(), input_schema.clone()),
            (output_relay.clone(), output_schema.clone()),
        ]);
        let compiled = CompiledWindowAggregateProgram::compile(
            &window_aggregate(set, &output_schema.arrow_schema()),
            &[input_relay],
            &output_relay,
            &relay_schemas,
            None,
            nervix_vm::CompileOptions {
                settings,
                window_message_width,
                ..nervix_vm::CompileOptions::default()
            },
        )
        .expect("the test window route should compile");
        let sketch_layout = compiled
            .route
            .demands
            .iter()
            .any(|demand| demand.sketch.is_some())
            .then(|| {
                WindowPaneLayout::for_width_and_step(Duration::from_secs(2), Duration::from_secs(1))
                    .verified("the test window has valid duration panes")
            });
        let max_state_bytes = sketch_layout.and_then(|_| NonZeroU64::new(1_048_576));
        let plan = WindowAccumulatorPlan::new([&compiled.route], sketch_layout, max_state_bytes);
        let state = WindowProcessorState::new(&plan, 1);
        Self {
            executor: Executor::default(),
            plan,
            compiled,
            input_schema,
            output_schema,
            state,
        }
    }

    /// Evaluate one batch of `columns`, in input schema order, whose rows carry `timestamps`
    /// as watermarks, admit every admissible row, and answer why the others were refused.
    pub(super) async fn admit(
        &mut self,
        columns: Vec<ArrayRef>,
        timestamps: &[i64],
    ) -> Vec<String> {
        let acks = vec![AckSet::empty(); timestamps.len()];
        self.admit_acknowledged(columns, timestamps, acks).await
    }

    /// Like [`Self::admit`], where each row's message carries the acknowledgement set at its index.
    pub(super) async fn admit_acknowledged(
        &mut self,
        columns: Vec<ArrayRef>,
        timestamps: &[i64],
        acks: Vec<AckSet>,
    ) -> Vec<String> {
        let schema = self.input_schema.arrow_schema();
        let batch = RecordBatch::try_new(StdArc::clone(&schema), columns)
            .expect("the test columns should match the input schema");
        let carrier = Arc::new(
            RuntimeRecordBatch::from_record_batch(schema, batch)
                .expect("the test batch should be a valid relay batch"),
        );
        let mut evaluated = evaluate_window_arguments(
            &self.executor,
            &self.plan,
            std::slice::from_ref(&self.compiled),
            &carrier,
            Timestamp::from_unix_nanos(1),
        )
        .await
        .expect("the test batch's arguments should evaluate");
        let mut refused = Vec::new();
        let mut run = Vec::new();
        for ((row, timestamp), acks) in timestamps.iter().enumerate().zip(acks) {
            if let Some(refusal) = evaluated.take_refusal(row) {
                refused.push(refusal.current_context().to_string());
                continue;
            }
            let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(
                Timestamp::from_unix_nanos(*timestamp),
                Timestamp::from_unix_nanos(*timestamp),
            );
            let record = RuntimeRow::new(carrier.clone(), row, metadata)
                .expect("every test row is inside its batch");
            let message = RelayMessage {
                key: None,
                record,
                acks,
            };
            run.push(WindowAdmission { message, row });
        }
        if let Err(error) = self
            .state
            .check_admission(&self.plan, Some(&evaluated.columns), &run)
        {
            refused.push(error.current_context().to_string());
        } else {
            self.state.admit(&evaluated.columns, run);
        }
        refused
    }

    pub(super) fn step(&mut self, count: usize, removed_at: i64) {
        let removed = self
            .state
            .retract_oldest(count, Timestamp::from_unix_nanos(removed_at));
        assert_eq!(removed.len(), count, "a test steps only over retained rows");
    }

    pub(super) async fn emit(
        &self,
    ) -> error_stack::Result<RuntimeRecordBatch, WindowProcessorError> {
        super::window_processor::evaluate_window_aggregate(
            &self.executor,
            &self.compiled,
            &self.state,
            &self.output_schema,
            Timestamp::from_unix_nanos(42),
        )
        .await
    }

    pub(super) async fn emitted(&self) -> RuntimeRecordBatch {
        self.emit()
            .await
            .expect("the window aggregate should evaluate")
    }
}

/// One field of a test schema whose optionality varies per field.
pub(super) struct OptionalTestField {
    pub(super) name: &'static str,
    pub(super) ty: ParseAsType,
    pub(super) optional: bool,
}

pub(super) fn test_optional_schema(fields: &[OptionalTestField]) -> Arc<super::CompiledSchema> {
    Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("test_schema"),
        fields: fields
            .iter()
            .map(|field| nervix_models::SchemaField {
                name: named(field.name),
                ty: field.ty.clone(),
                optional: field.optional,
                sensitive: false,
            })
            .collect(),
    }))
}

pub(super) async fn wasm_input_for_records(
    schema: &Arc<super::CompiledSchema>,
    records: Vec<RuntimeRow>,
) -> (WasmEnvelope, super::WasmAckMap) {
    let messages = records
        .into_iter()
        .map(|record| super::RelayMessage {
            key: string_branch_key("tenant", "test"),
            record,
            acks: AckSet::empty(),
        })
        .collect();
    let batch = super::RelayRecordBatch::from_messages(Arc::clone(schema), messages)
        .expect("test relay batch must build");
    let mut next_token = 1;
    wasm_envelope_from_relay_batch(
        &Executor::default(),
        &SharedRemoteAckTiming::default(),
        &batch,
        &mut next_token,
    )
    .await
    .expect("WASM input envelope must build")
}

pub(super) async fn wasm_input_for_values(
    schema: &Arc<super::CompiledSchema>,
    values: &[i32],
) -> (WasmEnvelope, super::WasmAckMap) {
    let records = values
        .iter()
        .map(|value| test_runtime_row([("value".to_string(), RuntimeValue::I32(*value))]))
        .collect();
    wasm_input_for_records(schema, records).await
}

pub(super) fn wasm_input_acks(envelope: &WasmEnvelope) -> &WasmAckSidecar {
    envelope
        .input_acks()
        .expect("test envelope must be a WASM input")
}

pub(super) fn validate_wasm_test_outputs(
    input_schema: &Arc<super::CompiledSchema>,
    output_schema: &Arc<super::CompiledSchema>,
    ack_map: &super::WasmAckMap,
    outputs: Vec<WasmEnvelope>,
) -> error_stack::Result<Vec<WasmMaterializedOutput>, WasmOutputError> {
    validate_wasm_test_output_groups(
        input_schema,
        vec![("output", Arc::clone(output_schema))],
        ack_map,
        outputs,
    )
}

pub(super) fn validate_wasm_test_output_groups(
    input_schema: &Arc<super::CompiledSchema>,
    schemas: Vec<(&str, Arc<super::CompiledSchema>)>,
    ack_map: &super::WasmAckMap,
    outputs: Vec<WasmEnvelope>,
) -> error_stack::Result<Vec<WasmMaterializedOutput>, WasmOutputError> {
    let output_schemas = schemas
        .into_iter()
        .map(|(relay, schema)| (named::<RelayName>(relay), schema))
        .collect::<Vec<_>>();
    let output_routes = super::RelayProcessorOutputsNode {
        routes: output_schemas
            .iter()
            .map(|(relay, _)| super::RelayProcessorOutputNode {
                relay: relay.clone(),
                construction: nervix_models::RouteConstruction::default(),
                flush_policy: None,
                pending: Vec::new(),
                flush_timer: BranchBufferTimer::default(),
                compiled_program: None,
                held: super::held_batches::HeldBatchLine::detached(
                    nervix_models::HeldMemoryHolder::Buffers,
                )
                .buffer(),
            })
            .collect(),
    };
    WasmOutputValidator {
        ack_map,
        input_schema,
        output_schemas: &output_schemas,
        output_routes: &output_routes,
    }
    .validate(outputs)
}

pub(super) fn wasm_test_output(
    columns: Vec<WasmOutputColumnRef>,
    rows: Vec<WasmOutputRow>,
) -> WasmEnvelope {
    WasmEnvelope::output(
        Vec::new(),
        vec![WasmRoutedOutput::new(
            "output",
            columns,
            WasmAckSidecar {
                rows,
                acked: Vec::new(),
                nacked: Vec::new(),
                message_errors: Vec::new(),
            },
        )],
    )
}

pub(super) fn wasm_test_generated_output(
    generated_arrow_ipc_batch: Vec<u8>,
    columns: Vec<WasmOutputColumnRef>,
    rows: Vec<WasmOutputRow>,
) -> WasmEnvelope {
    WasmEnvelope::output(
        generated_arrow_ipc_batch,
        vec![WasmRoutedOutput::new(
            "output",
            columns,
            WasmAckSidecar {
                rows,
                acked: Vec::new(),
                nacked: Vec::new(),
                message_errors: Vec::new(),
            },
        )],
    )
}

pub(super) fn wasm_guest_column(field: arrow_schema::Field, array: ArrayRef) -> Vec<u8> {
    let schema = StdArc::new(ArrowSchema::new(vec![field.with_name("")]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![array]).expect("guest column batch must build");
    wasm_guest_stream(schema, &[batch])
}

pub(super) fn wasm_generated_pool(
    fields: Vec<arrow_schema::Field>,
    arrays: Vec<ArrayRef>,
) -> Vec<u8> {
    let schema = StdArc::new(ArrowSchema::new(
        fields
            .into_iter()
            .map(|field| field.with_name(""))
            .collect::<Vec<_>>(),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), arrays).expect("generated pool batch must build");
    wasm_guest_stream(schema, &[batch])
}

pub(super) fn wasm_guest_stream(schema: StdArc<ArrowSchema>, batches: &[RecordBatch]) -> Vec<u8> {
    let mut ipc = Vec::new();
    {
        let mut writer =
            StreamWriter::try_new(&mut ipc, &schema).expect("guest column writer must build");
        for batch in batches {
            writer.write(batch).expect("guest column must encode");
        }
        writer.finish().expect("guest column stream must finish");
    }
    ipc
}

/// Lowers `construction` as an ingestor's plan does and binds it as the ingestor's start does, for
/// tests whose subject is the bound route program.
pub(super) fn bind_ingestor_route_for_test(
    identifier: &ModelName,
    metadata: nervix_models::IngestorMetadataDeclaration,
    allow_header_reads: bool,
    construction: &RouteConstruction,
    schemas: RuntimeVmSchemaPair,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    let lowered = LoweredConstruction::transforming(
        construction,
        schemas.input.as_ref(),
        schemas.output.as_ref(),
    )
    .assured("the fixture route lowers against its schemas");
    bind_ingestor_filter_map_program(
        identifier,
        metadata,
        nervix_models::IngestorPayloadDeclaration::BYTES,
        allow_header_reads,
        &lowered,
        schemas,
        context,
    )
}

/// Plans the ingestors and reingestors of `models` as the installed schedule would.
pub(super) fn planned_entrypoints_for_test(
    domain: &DomainName,
    models: Vec<nervix_models::Model>,
) -> EntrypointPlans {
    let nodes = models.into_iter().map(scheduled_model);
    let ScheduledDomain {
        schedule,
        placement,
    } = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
    let activation = DomainActivationPlan::from_scheduled_nodes(domain, &schedule.nodes)
        .assured("the fixture surfaces resolve");
    EntrypointPlans::from_scheduled_nodes(
        domain,
        &schedule.nodes,
        &placement,
        &activation,
        &nervix_models::PartitionTopology::default(),
        &BTreeMap::new(),
    )
    .assured("the fixture entrypoints plan")
}

/// The relays an entrypoint test plans over: every relay holds one schema of `fields`, decoded by
/// the JSON codec `payload_codec`, and is parametrized by `by_<relay>` over `branch_fields` when those
/// are given and unparametrized otherwise.
/// The decisions a domain build makes for one [`EntrypointTestDomain`].
pub(super) struct EntrypointTestPlans {
    pub(super) entrypoints: EntrypointPlans,
    pub(super) scheduled: ScheduledDomain,
}

pub(super) struct EntrypointTestDomain<'a> {
    pub(super) relays: &'a [&'a str],
    pub(super) fields: &'a [(&'a str, ParseAsType)],
    pub(super) branch_fields: &'a [(&'a str, ParseAsType)],
}

impl EntrypointTestDomain<'_> {
    fn schema_fields(fields: &[(&str, ParseAsType)]) -> Vec<SchemaField> {
        fields
            .iter()
            .map(|(name, ty)| SchemaField {
                name: named(name),
                ty: ty.clone(),
                optional: false,
                sensitive: false,
            })
            .collect()
    }

    fn wire_type(ty: &ParseAsType) -> nervix_models::JsonType {
        match ty {
            ParseAsType::String => nervix_models::JsonType::String,
            ParseAsType::Bool => nervix_models::JsonType::Boolean,
            _ => nervix_models::JsonType::Integer,
        }
    }

    /// The branch schema every parametrized relay of this domain resolves to.
    pub(super) fn parametrization(&self, relay: &str) -> ResolvedParametrization {
        if self.branch_fields.is_empty() {
            return ResolvedParametrization::unparametrized();
        }
        ResolvedParametrization::parametrized(
            named(&format!("by_{relay}")),
            CreateSchema {
                labels: Default::default(),
                name: named("entrypoint_branch"),
                fields: Self::schema_fields(self.branch_fields),
            },
            nervix_models::ResolvedParametrizerPartitions::ONE,
        )
    }

    /// Plans the ingestors and reingestors among `models` in this domain.
    pub(super) fn plan(
        &self,
        domain: &DomainName,
        models: Vec<nervix_models::Model>,
    ) -> EntrypointPlans {
        self.plans(domain, models).entrypoints
    }

    /// Plans this domain with `models` scheduled in it, as a domain build decides it.
    pub(super) fn plans(
        &self,
        domain: &DomainName,
        models: Vec<nervix_models::Model>,
    ) -> EntrypointTestPlans {
        let fingerprint = SchemaFingerprint::from_digest([1; 32]);
        let mut nodes = vec![
            NodeSchedule::new(
                nervix_models::Model::Schema(CreateSchema {
                    labels: Default::default(),
                    name: named("entrypoint_payload"),
                    fields: Self::schema_fields(self.fields),
                }),
                fingerprint,
            ),
            NodeSchedule::new(
                nervix_models::Model::Schema(CreateSchema {
                    labels: Default::default(),
                    name: named("entrypoint_branch"),
                    fields: Self::schema_fields(self.branch_fields),
                }),
                fingerprint,
            ),
            NodeSchedule::new(
                nervix_models::Model::WireJsonSchema(nervix_models::CreateJsonWireSchema {
                    labels: Default::default(),
                    name: named("entrypoint_wire"),
                    strictness: Default::default(),
                    fields: self
                        .fields
                        .iter()
                        .map(|(name, ty)| nervix_models::WireSchemaField {
                            name: named(name),
                            ty: Self::wire_type(ty),
                            optional: false,
                        })
                        .collect(),
                }),
                fingerprint,
            ),
            NodeSchedule::new(
                nervix_models::Model::Codec(nervix_models::CreateCodec {
                    labels: Default::default(),
                    name: named("payload_codec"),
                    wire_format: nervix_models::CodecWireFormat::Json {
                        wire_schema: named("entrypoint_wire"),
                    },
                    schema: named("entrypoint_payload"),
                    encoding_rules: Vec::new(),
                }),
                fingerprint,
            ),
        ];
        for relay in self.relays {
            let parametrization = if self.branch_fields.is_empty() {
                nervix_models::RelayParametrization::unparametrized()
            } else {
                let parametrizer = named::<ParametrizerName>(&format!("by_{relay}"));
                nodes.push(NodeSchedule::new(
                    nervix_models::Model::Parametrizer(CreateParametrizer {
                        labels: Default::default(),
                        name: parametrizer.clone(),
                        schema: named("entrypoint_branch"),
                        ttl: "5m".to_string(),
                        partitions: nervix_models::ParametrizerPartitions::ONE,
                        max_branches: nonzero_ext::nonzero!(1024u64),
                    }),
                    fingerprint,
                ));
                nervix_models::RelayParametrization::parametrized_by(parametrizer)
            };
            nodes.push(
                NodeSchedule::new(
                    nervix_models::Model::Relay(CreateRelay {
                        labels: Default::default(),
                        name: named(relay),
                        schema: named("entrypoint_payload"),
                        buffer: nonzero_capacity(2),
                        parametrization,
                        materialized_state: None,
                    }),
                    fingerprint,
                )
                .with_resolved_parametrization(Some(self.parametrization(relay))),
            );
        }
        for model in models {
            nodes.push(NodeSchedule::new(model, fingerprint));
        }
        let scheduled = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
        let activation =
            DomainActivationPlan::from_scheduled_nodes(domain, &scheduled.schedule.nodes)
                .assured("the fixture surfaces resolve");
        let entrypoints = EntrypointPlans::from_scheduled_nodes(
            domain,
            &scheduled.schedule.nodes,
            &scheduled.placement,
            &activation,
            &nervix_models::PartitionTopology::default(),
            &BTreeMap::new(),
        )
        .assured("the fixture entrypoints plan");
        EntrypointTestPlans {
            entrypoints,
            scheduled,
        }
    }

    /// Plans `reingestor` in this domain.
    pub(super) fn plan_reingestor(
        &self,
        domain: &DomainName,
        reingestor: CreateReingestor,
    ) -> Arc<ReingestorPlan> {
        let name = reingestor.name.clone();
        self.plan(domain, vec![nervix_models::Model::Reingestor(reingestor)])
            .reingestor(&name)
            .cloned()
            .assured("the fixture schedules the reingestor")
    }

    /// The compiled schema every relay of this domain carries at runtime.
    pub(super) fn relay_schema(&self) -> Arc<CompiledSchema> {
        test_schema(self.fields)
    }

    /// The JSON codec `payload_codec` compiled as a domain build installs it.
    pub(super) fn codec(&self) -> Arc<CompiledCodec> {
        crate::runtime_schema::compile_codec(
            &nervix_models::CreateCodec {
                labels: Default::default(),
                name: named("payload_codec"),
                wire_format: nervix_models::CodecWireFormat::Json {
                    wire_schema: named("entrypoint_wire"),
                },
                schema: named("entrypoint_payload"),
                encoding_rules: Vec::new(),
            },
            self.relay_schema(),
            nervix_models::ResolvedCodecWireFormat::Json(
                (&nervix_models::CreateJsonWireSchema {
                    labels: Default::default(),
                    name: named("entrypoint_wire"),
                    strictness: Default::default(),
                    fields: self
                        .fields
                        .iter()
                        .map(|(name, ty)| nervix_models::WireSchemaField {
                            name: named(name),
                            ty: Self::wire_type(ty),
                            optional: false,
                        })
                        .collect(),
                })
                    .into(),
            ),
        )
        .assured("the fixture codec compiles")
    }
}

pub(super) fn scheduled_model(model: nervix_models::Model) -> NodeSchedule {
    let resolved_parametrization = match &model {
        nervix_models::Model::Relay(model) => {
            assert!(
                model.parametrization.is_unparametrized(),
                "parametrized schedule fixtures must provide their resolved branch and schema"
            );
            Some(ResolvedParametrization::unparametrized())
        }
        nervix_models::Model::Generator(model) => {
            assert_unparametrized_schedule_fixture(&model.parametrized_by)
        }
        nervix_models::Model::Inferencer(model) => {
            assert_unparametrized_schedule_fixture(&model.parametrized_by)
        }
        nervix_models::Model::WasmProcessor(model) => {
            assert_unparametrized_schedule_fixture(&model.parametrized_by)
        }
        nervix_models::Model::Deduplicator(model) => {
            assert_unparametrized_schedule_fixture(&model.parametrized_by)
        }
        nervix_models::Model::Correlator(model) => {
            assert_unparametrized_schedule_fixture(&model.parametrized_by)
        }
        nervix_models::Model::Junction(model) => {
            assert_unparametrized_schedule_fixture(&model.parametrized_by)
        }
        nervix_models::Model::Reorderer(model) => {
            assert_unparametrized_schedule_fixture(&model.parametrized_by)
        }
        nervix_models::Model::WindowProcessor(model) => {
            assert_unparametrized_schedule_fixture(&model.parametrized_by)
        }
        _ => None,
    };
    NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))
        .with_resolved_parametrization(resolved_parametrization)
        .placed_on(
            Some(ClusterNodeName::parse("node-1").expect("valid name")),
            vec![ClusterNodeName::parse("node-1").expect("valid name")],
        )
}

/// The graph node that `statement` creates, scheduled as [`scheduled_model`] schedules its Model.
/// The statement names no resource.
pub(super) fn scheduled_statement(statement: &str) -> NodeSchedule {
    let Statement::Create(created) = nervix_plexus::statement::parse_statement(statement)
        .assured("the fixture uses complete current statements")
    else {
        panic!("the fixture only creates graph Models");
    };
    let model: nervix_models::Model = (*created.body)
        .try_map_resource_versions(|_, _| -> Result<u64, std::convert::Infallible> {
            unreachable!("these literal statements bind no resources")
        })
        .assured("models without resource references need no resolution");
    scheduled_model(model)
}

/// `domain` with `by_tenant`, a parametrizer of one partition which `owner` owns.
pub(super) fn scheduled_single_partition(domain: &DomainName, owner: &str) -> ScheduledDomain {
    let owner = named::<ClusterNodeName>(owner);
    let key_schema = scheduled_model(nervix_models::Model::Schema(CreateSchema {
        labels: Default::default(),
        name: named("tenant_key"),
        fields: vec![SchemaField {
            name: named("tenant"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    }));
    let parametrizer = scheduled_model(nervix_models::Model::Parametrizer(CreateParametrizer {
        labels: Default::default(),
        name: named("by_tenant"),
        schema: named("tenant_key"),
        ttl: "1h".to_string(),
        partitions: nervix_models::ParametrizerPartitions::ONE,
        max_branches: nonzero_ext::nonzero!(64u64),
    }))
    .placed_on(Some(owner.clone()), vec![owner]);
    ScheduledDomain::new(domain.clone(), vec![key_schema, parametrizer], Vec::new())
}

fn assert_unparametrized_schedule_fixture(
    parametrization: &nervix_models::NodeParametrization,
) -> Option<ResolvedParametrization> {
    assert!(
        parametrization.is_unparametrized(),
        "parametrized schedule fixtures must provide their resolved branch and schema"
    );
    Some(ResolvedParametrization::unparametrized())
}

/// The unparametrized junction `name`, which sends each row it reads from `input` on to `output` at
/// once, placed on node-1.
pub(super) fn test_junction(name: &str, input: &str, output: &str) -> NodeSchedule {
    let mut output_routes = nervix_models::ProcessorOutputs::single(named(output))
        .with_flush_policy(nervix_models::FlushPolicy::Immediate);
    for route in &mut output_routes.routes {
        route.construction.inherit = Some(nervix_models::Inheritance::All);
    }
    scheduled_model(nervix_models::Model::Junction(
        nervix_models::CreateJunction {
            labels: Default::default(),
            name: named(name),
            from: nervix_models::ProcessorInputs::single(named(input)),
            output_routes,
            parametrized_by: nervix_models::NodeParametrization::unparametrized(),
            mode: nervix_models::AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: nervix_models::ErrorArms::NONE,
        },
    ))
}

/// The schema `event` of one required `seq`, and the unparametrized relays `relays` of it, which
/// junctions such as [`test_junction`] read and write in a revision.
pub(super) fn test_event_relays(relays: &[&str]) -> Vec<NodeSchedule> {
    let mut nodes = vec![scheduled_model(nervix_models::Model::Schema(
        CreateSchema {
            labels: Default::default(),
            name: named("event"),
            fields: vec![SchemaField {
                name: named("seq"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            }],
        },
    ))];
    for relay in relays {
        nodes.push(scheduled_model(nervix_models::Model::Relay(
            nervix_models::CreateRelay {
                labels: Default::default(),
                name: named(relay),
                schema: named("event"),
                buffer: NonZeroUsize::new(2).assured("two is not zero"),
                parametrization: nervix_models::RelayParametrization::unparametrized(),
                materialized_state: None,
            },
        )));
    }
    nodes
}

pub(super) fn install_test_domain_execution(
    runtime: &Runtime,
    domain: &DomainName,
    nodes: Vec<NodeSchedule>,
    routing: DomainRoutingSnapshot,
) {
    install_test_domain_revision(
        runtime,
        domain,
        test_execution_revision(domain, nodes),
        routing,
    );
}

/// One record a domain keeps in motion until this node installs the revision it waits for, as a
/// record whose partition moved does.
pub(crate) struct RecordInMotion {
    runtime: Runtime,
    work: NodeQuiesceWorkGuard,
}

impl RecordInMotion {
    /// Ends the application of `revision`, which installs `domain` on `runtime` with one record in
    /// motion.
    #[cfg(feature = "shuttle")]
    pub(crate) fn installed_by(runtime: &Runtime, domain: &DomainName, revision: u64) -> Self {
        let record = Self::run(runtime, domain);
        runtime.record_applied_runtime_revision(revision, []);
        record
    }

    /// Runs `domain` on `runtime` with one record in motion.
    pub(crate) fn run(runtime: &Runtime, domain: &DomainName) -> Self {
        install_test_domain_execution(
            runtime,
            domain,
            test_event_relays(&["orders"]),
            DomainRoutingSnapshot::default(),
        );
        let counters = runtime.node_quiesce_counters(
            domain,
            NodeRef::new(ModelKind::Junction, named::<ModelName>("route")),
        );
        Self {
            runtime: runtime.clone(),
            work: NodeQuiesceWorkGuard::begin(counters),
        }
    }

    /// Ends the application of `revision`, which lets the record go on and leave the node.
    pub(crate) fn apply(self, revision: u64) {
        let Self { runtime, work } = self;
        runtime.record_applied_runtime_revision(revision, []);
        drop(work);
    }
}

/// The revision of `domain` that schedules no node and commits `topology`, as the cluster commits
/// the partitions it observed for the domain's ingestors.
pub(super) fn test_topology_revision(
    domain: &DomainName,
    topology: nervix_models::PartitionTopology,
) -> Arc<ExecutionRevision> {
    let mut scheduled = ScheduledDomain::new(domain.clone(), Vec::new(), Vec::new());
    scheduled.schedule.partition_topology = topology;
    ExecutionRevision::from_scheduled(&scheduled)
        .assured("the test fixture schedules a complete domain revision")
}

/// Installs `revision` as the execution of `domain` through the path that installs every rebuilt
/// execution, which announces it to the waits on what it commits.
pub(super) fn install_test_domain_revision(
    runtime: &Runtime,
    domain: &DomainName,
    revision: Arc<ExecutionRevision>,
    routing: DomainRoutingSnapshot,
) {
    let (shutdown, _) = watch::channel(false);
    runtime.install_domain_execution(
        domain,
        DomainExecution {
            mqtt_ingestor_clients: HashMap::default(),
            revision,
            start_version: 0,
            domain_clock: test_domain_clock(domain),
            shutdown,
            routing: runtime.stage_domain_routing(domain, routing),

            parametrized_entrypoints: HashMap::default(),
            endpoint_routes: HashMap::default(),
            node_tasks: HashMap::default(),
            emitter_tasks: HashMap::default(),
            generator_tasks: HashMap::default(),
            reingestor_tasks: HashMap::default(),
            placement_tasks: HashMap::default(),
            relay_state_tasks: BTreeMap::default(),
            relay_owner_tasks: BTreeMap::default(),
            tasks: Vec::new(),
        },
    );
}

/// A planned move that has frozen the unit it moves, as a move does before it captures the unit's
/// state for the next owner.
pub(super) struct FreezingMove {
    coordination: CoordinationIdentity,
    freeze: Arc<OwnershipHandoffFreezeState>,
}

impl FreezingMove {
    /// Freezes `unit` on `runtime`'s node once the unit has no work left. A unit that still has
    /// some stays as it is, and its move would look again once that work ended.
    pub(super) fn begin(runtime: &Runtime, unit: &DomainNodeUnitRef) -> Option<Self> {
        let coordination = CoordinationIdentity::new(named("coordinator"), 1, 1);
        let member = NodeUnitRef::new(unit.entity.node.clone(), unit.unit);
        let drained = runtime.freeze_drained_ownership_handoff(
            &coordination,
            &unit.entity.domain,
            &[],
            &EntityGateTargets::Units(vec![member]),
        );
        if !drained.is_drained() {
            return None;
        }
        let freeze = runtime
            .inner
            .frozen_ownership_handoff_entities
            .get(unit)
            .assured("a drained unit was frozen just above")
            .clone();
        Some(Self {
            coordination,
            freeze,
        })
    }

    /// Gives the move up, so the unit goes on where it is.
    pub(super) fn give_up(self) {
        self.freeze.remove(&self.coordination);
    }
}

/// Schedules the parametrizer `by_tenant` in `domain`, through which a node finds the partition
/// that decides about a key's branch.
pub(super) fn schedule_parametrizer(runtime: &Runtime, domain: &DomainName) {
    let key_schema = nervix_models::Model::Schema(nervix_models::CreateSchema {
        labels: Default::default(),
        name: named("tenant_key"),
        fields: vec![nervix_models::SchemaField {
            name: named("tenant"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    });
    let parametrizer = nervix_models::Model::Parametrizer(nervix_models::CreateParametrizer {
        labels: Default::default(),
        name: named("by_tenant"),
        schema: named("tenant_key"),
        ttl: "5m".to_string(),
        partitions: nervix_models::ParametrizerPartitions::ONE,
        max_branches: nonzero_ext::nonzero!(1024u64),
    });
    install_test_domain_execution(
        runtime,
        domain,
        vec![scheduled_model(key_schema), scheduled_model(parametrizer)],
        DomainRoutingSnapshot::default(),
    );
}

/// What a handoff of the single unit of `node` is planned against while `scheduled` is committed.
pub(super) fn single_unit_base(scheduled: &ScheduledDomain, node: &NodeRef) -> [u8; 32] {
    crate::registry::OwnershipFingerprints::of(scheduled)
        .assured("the fixture schedule has ownership fingerprints")
        .base(&NodeUnitRef::new(node.clone(), Unit::SINGLE))
}

/// What a handoff of the single unit of `node` that commits `scheduled` leaves committed.
pub(super) fn single_unit_target(scheduled: &ScheduledDomain, node: &NodeRef) -> [u8; 32] {
    crate::registry::OwnershipFingerprints::of(scheduled)
        .assured("the fixture schedule has ownership fingerprints")
        .target(&NodeUnitRef::new(node.clone(), Unit::SINGLE))
}

pub(super) fn test_execution_revision(
    domain: &DomainName,
    nodes: Vec<NodeSchedule>,
) -> Arc<ExecutionRevision> {
    ExecutionRevision::from_scheduled(&ScheduledDomain::new(domain.clone(), nodes, Vec::new()))
        .assured("the test fixture schedules a complete domain revision")
}

/// The revision of `domain` in which the partition count of its parametrizer `by_tenant` changes as
/// `epoch` says. Every partition of the parametrizer runs on node-1, and so does every unit of
/// `followers`, whose branches `by_tenant` divides.
pub(super) fn test_repartitioning_revision(
    domain: &DomainName,
    epoch: &nervix_models::ParametrizerPartitionEpoch,
    followers: impl IntoIterator<Item = nervix_models::Model>,
) -> Arc<ExecutionRevision> {
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let key = CreateSchema {
        labels: Default::default(),
        name: named("tenant_key"),
        fields: vec![SchemaField {
            name: named("tenant"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    };
    let declared = match epoch.partitions {
        nervix_models::ResolvedParametrizerPartitions::Direct(count) => {
            nervix_models::ParametrizerPartitions::Direct(count)
        }
        nervix_models::ResolvedParametrizerPartitions::Inherited(_) => {
            nervix_models::ParametrizerPartitions::Inherited
        }
    };
    let mut units = epoch.partitions.units();
    units.extend(epoch.holding_units());
    let divided = |model: nervix_models::Model| {
        NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))
            .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
                parametrizer.clone(),
                key.clone(),
                epoch.partitions,
            )))
            .with_units(&units)
            .placed_on(Some(named("node-1")), vec![named("node-1")])
    };
    let mut nodes = test_event_relays(&[]);
    nodes.push(scheduled_model(nervix_models::Model::Schema(key.clone())));
    nodes.push(divided(nervix_models::Model::Parametrizer(
        CreateParametrizer {
            labels: Default::default(),
            name: parametrizer.clone(),
            schema: key.name.clone(),
            ttl: "5m".to_string(),
            partitions: declared,
            max_branches: nonzero_ext::nonzero!(1024u64),
        },
    )));
    for follower in followers {
        nodes.push(divided(follower));
    }
    let scheduled = ScheduledDomain::new(domain.clone(), nodes, Vec::new())
        .with_partition_epochs(BTreeMap::from([(parametrizer.clone(), epoch.clone())]));
    ExecutionRevision::from_scheduled(&scheduled)
        .assured("the test fixture schedules a complete domain revision")
}

/// The relay `name` of the schema `event`, whose branches the parametrizer `by_tenant` divides.
pub(super) fn test_tenant_relay(
    name: &str,
    materialized_state: Option<nervix_models::MaterializedRelayState>,
) -> nervix_models::Model {
    nervix_models::Model::Relay(nervix_models::CreateRelay {
        labels: Default::default(),
        name: named(name),
        schema: named("event"),
        buffer: NonZeroUsize::new(2).assured("two is not zero"),
        parametrization: nervix_models::RelayParametrization::parametrized_by(named("by_tenant")),
        materialized_state,
    })
}

/// Adds `entity` to `revision`, a revision built here and not yet installed, with each of `units`
/// running on `node`. A partition claim step that asks one of those units then finds its owner.
pub(super) fn place_test_units(
    revision: &mut Arc<ExecutionRevision>,
    entity: &NodeRef,
    units: impl IntoIterator<Item = Unit>,
    node: &ClusterNodeName,
) {
    let units = units
        .into_iter()
        .map(|unit| {
            let placement = crate::registry::ExecutionUnit {
                primary_node: Some(node.clone()),
                assigned_nodes: vec![node.clone()],
                ownership_transition: None,
                wasm_state_generations: None,
                wasm_state_reset: None,
            };
            (unit, placement)
        })
        .collect();
    let placed = crate::registry::ExecutionNode {
        identifier: entity.identifier.clone(),
        identity: entity.clone(),
        resolved_parametrization: None,
        schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
        inferencer_model: None,
        units,
        materialized_relay: false,
        parametrizer: None,
        ownership_state_components: Vec::new(),
        gate_relays: Vec::new(),
        executes_on_every_cluster_node: false,
        partition_transition: None,
    };
    Arc::get_mut(revision)
        .assured("the revision was built here and is not shared yet")
        .nodes
        .insert(entity.clone(), placed);
}

pub(super) fn junction_branch_template(
    processor: &str,
    input_relay: &str,
) -> super::BranchTemplate {
    let processor = named::<ModelName>(processor);
    let input_relay = named::<RelayName>(input_relay);
    super::BranchTemplate {
        revision: super::ProcessorPlanRevision::new(),
        owner: NodeUnitRef::new(
            NodeRef::new(ModelKind::Junction, RelayName::from(&processor.clone())),
            Unit::SINGLE,
        ),
        root_relay: input_relay.clone(),
        parametrizer: None,
        branch_ttl: None,
        branch_max_branches: None,
        relays: HashMap::default(),
        processors: [(
            processor.clone(),
            super::RelayProcessorTemplate {
                kind: ModelKind::Junction,
                processor,
                input_relays: vec![input_relay],
                input_collect_policies: HashMap::default(),
                from_where: HashMap::default(),
                compiled_from_where: HashMap::default(),
                filter_where: None,
                compiled_filter_where: HashMap::default(),
                materialized_state: Vec::new(),
                operation: super::RelayProcessorOperationTemplate::Junction {
                    output_routes: super::RelayProcessorOutputsTemplate { routes: Vec::new() },
                },
            },
        )]
        .into_iter()
        .collect(),
        wasm_state_reset: None,
        partition_transition: None,
    }
}

pub(super) fn quiesce_test_batch() -> super::RelayRecordBatch {
    super::RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
        AckSet::empty(),
    )
    .expect("quiesce test batch should build")
}

/// A relay of `domain` on `runtime` that takes in what other nodes forward to its consumers here.
pub(super) fn receiving_relay(
    runtime: &Runtime,
    domain: &DomainName,
    relay: &RelayName,
) -> Arc<RelayBoundaryServices> {
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        runtime.domain_ack_root_tracker(domain),
    ));
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        services.fanout.clone(),
    );
    install_test_domain_execution(
        runtime,
        domain,
        Vec::new(),
        DomainRoutingSnapshot {
            relay_schemas: HashMap::from_iter([(
                relay.clone(),
                test_schema(&[("value", ParseAsType::I64)]),
            )]),
            relay_services: HashMap::from_iter([(relay.clone(), services.clone())]),
            ..DomainRoutingSnapshot::default()
        },
    );
    services
}

/// One row that `node-a` forwarded to the consumers `relay` has here, and waits for.
pub(super) async fn forwarded_row(
    runtime: &Runtime,
    domain: &DomainName,
    relay: &RelayName,
) -> RelayPayload {
    let batch_ipc = quiesce_test_batch()
        .batch
        .encode_arrow_ipc(runtime.executor())
        .await
        .assured("the fixture's one row encodes");
    RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [1; 16],
            sequence: 0,
        },
        route: RelayPayloadRoute::Routed(RelayMessagePosition::new([1; 16], 0)),
        domain: domain.clone(),
        relay: relay.clone(),
        unit: Unit::SINGLE,
        key: BranchKey::to_remote_key(&None),
        branch: None,
        batch_ipc,
        metadata: vec![test_runtime_row([]).metadata().to_remote()],
        acks: vec![Some(RemoteAckRegistration {
            ack_id: 1,
            registrar: ClusterNodeIdentity::new(
                ClusterNodeName::parse("node-a").assured("the fixture's node name is valid"),
                ClusterNodeIncarnation::new(1),
            ),
        })],
        admission: None,
    }
}

/// One graph node as a cluster node runs it: the acknowledgement roots of its domain there and the
/// count of its own work.
#[cfg(feature = "shuttle")]
pub(crate) struct RowHolder {
    roots: Arc<AckRootTracker>,
    work: Arc<NodeQuiesceCounters>,
}

#[cfg(feature = "shuttle")]
impl RowHolder {
    /// `holder` as the node of `runtime` installs it with the graph of `domain`. That precedes every
    /// row, so a held question about the domain registers with these counts before one falls.
    pub(crate) fn install(runtime: &Runtime, domain: &DomainName, holder: NodeRef) -> Self {
        Self {
            roots: runtime.domain_ack_root_tracker(domain),
            work: runtime.node_quiesce_counters(domain, holder),
        }
    }

    /// Takes in a row that entered the domain on this node, beside what whoever has to confirm its
    /// outcome waits on: the ingestor that read the row, or the watch that tells the node which
    /// forwarded it.
    pub(crate) fn take_row(&self) -> (RowInHand, AckCompletion) {
        let (acknowledgement, completion) =
            AckSet::confirmed_roots(RootCounts::Domain(self.roots.clone()));
        let row = RowInHand {
            work: NodeQuiesceWorkGuard::begin(self.work.clone()),
            acknowledgement,
        };
        (row, completion)
    }

    /// Takes up a row that a retry held here, whose `acknowledgement` is still open.
    pub(crate) fn take_up(&self, acknowledgement: AckSet) -> RowInHand {
        RowInHand {
            work: NodeQuiesceWorkGuard::begin(self.work.clone()),
            acknowledgement,
        }
    }
}

/// One row a graph node has in hand, counted among its work, and the acknowledgement it owes for
/// the row.
#[cfg(feature = "shuttle")]
pub(crate) struct RowInHand {
    work: NodeQuiesceWorkGuard,
    acknowledgement: AckSet,
}

#[cfg(feature = "shuttle")]
impl RowInHand {
    /// The acknowledgement the holder keeps when it forwards the row, answered once the other node
    /// reports the row's outcome.
    pub(crate) fn acknowledgement(&self) -> AckSet {
        self.acknowledgement.clone()
    }

    /// Answers for the row and then lets go of it, as every holder of a row does.
    pub(crate) fn finish(self) {
        self.acknowledgement.ack_success();
        drop(self.work);
    }

    /// Lets go of the row and leaves its acknowledgement open: another node has the row now, or a
    /// retry holds it, which is no work in motion.
    pub(crate) fn let_go(self) {
        drop(self.work);
    }
}

pub(super) async fn wait_for_persisted_runtime_state_lsm(
    runtime: &super::Runtime,
    placement: &RuntimeStatePlacement,
    expected_lsm: u64,
) {
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("test runtime should have a state store")
        .clone();
    timeout(Duration::from_secs(1), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if store
                .latest_snapshot(placement)
                .expect("snapshot lookup should succeed")
                .is_some_and(|snapshot| snapshot.lsm == expected_lsm)
            {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("dirty state should persist within the snapshot interval");
}

pub(super) fn input_schema() -> Arc<CompiledSchema> {
    static SCHEMA: OnceLock<Arc<CompiledSchema>> = OnceLock::new();
    let value = FieldName::parse("value").expect("valid field name");
    SCHEMA
        .get_or_init(|| {
            Arc::new(compile_schema(&CreateSchema {
                labels: Default::default(),
                name: SchemaName::from(
                    &ModelName::parse("emitter_input").expect("valid schema name"),
                ),
                fields: vec![nervix_models::SchemaField {
                    name: value,
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            }))
        })
        .clone()
}

pub(super) fn input_batch_with(value: i64, timestamp: i64, acks: AckSet) -> RelayRecordBatch {
    RelayRecordBatch::single(
        input_schema(),
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(timestamp)),
        acks,
    )
    .expect("valid emitter input batch")
}

pub(super) fn input_batch() -> RelayRecordBatch {
    input_batch_with(1, 0, AckSet::empty())
}

pub(super) fn input_value(batch: &RelayRecordBatch) -> i64 {
    let record = batch.runtime_row(0).expect("batch must contain one row");
    let Ok(Some(RuntimeValue::I64(value))) = record.value("value") else {
        panic!("test batch must contain an I64 value")
    };
    value
}

pub(super) fn emitter_context() -> EmitterConnectorContext {
    let domain = DomainName::parse("emitter_tests").expect("valid domain");
    let runtime = Runtime::default();
    let emitter = EmitterName::parse("output").assured("fixture emitter name is valid");
    let key = DomainNodeUnitRef::single(DomainNodeRef::node_in(
        domain.clone(),
        ModelKind::Emitter,
        emitter.clone(),
    ));
    EmitterConnectorContext {
        readiness: runtime.register_emitter_readiness(&key),
        routing: StdArc::new(ArcSwap::from_pointee(DomainRoutingSnapshot::default())),
        metrics_dirty: BranchMetricsMark::default(),
        status: runtime.emitter_status(&key),
        confirmation_waits: runtime.emitter_confirmation_counter(&key),
        interactions: runtime.inner.metrics.register_emitter_interactions(
            &domain,
            &emitter,
            Unit::SINGLE,
            None,
            nervix_models::EmitterEntityKind::Kafka(nervix_models::KafkaEmitterEntity::Topic),
        ),
        remote_ack_timing: runtime.remote_ack_timing().clone(),
        task_end: nervix_primitives::sync::CancellationToken::new(),
        client_stop: nervix_connector::ClientReceiveStop::default(),
        lost_in_flight: None,
        runtime,
        clock: test_domain_clock(&domain),
        domain,
        emitter,
        unit: Unit::SINGLE,
        udfs: None,
    }
}

/// A completed owner must leave no runtime event queued. Refresh the task's cooperative budget
/// before polling the shared asynchronous receive API, so budget exhaustion cannot hide an event.
pub(crate) async fn assert_no_runtime_events(events: &mut broadcast::Receiver<RuntimeEvent>) {
    nervix_primitives::task::yield_now().await;
    let mut received = std::pin::pin!(events.recv());
    assert!(
        futures_util::poll!(received.as_mut()).is_pending(),
        "accepted worker pressure emits no runtime event"
    );
}

/// An executor with one permit in every CPU semaphore, so a test can keep a semaphore's only permit
/// busy.
pub(crate) fn single_worker_executor() -> Executor {
    let one = NonZeroUsize::MIN;
    Executor::new(nervix_execution::ExecutionConfig {
        permits: nervix_execution::CpuPermitCounts {
            data_path: one,
            password: one,
            control: one,
        },
        connector_blocking_permits: Some(one),
        ..nervix_execution::ExecutionConfig::default()
    })
    .expect("the default budgets hold the default operation limits")
}

/// An executor whose whole bulk class is half a mebibyte, for tests of work too large for it.
pub(crate) fn small_bulk_executor() -> Executor {
    Executor::new(nervix_execution::ExecutionConfig {
        budgets: nervix_execution::MemoryBudgets {
            bulk: ubyte::ByteUnit::Kibibyte(512),
            ..nervix_execution::MemoryBudgets::default()
        },
        limits: nervix_execution::OperationLimits {
            snapshot_section_bytes: ubyte::ByteUnit::Kibibyte(64),
            snapshot_record_bytes: ubyte::ByteUnit::Kibibyte(16),
            snapshot_header_bytes: ubyte::ByteUnit::Kibibyte(16),
            bulk_chunk_bytes: ubyte::ByteUnit::Kibibyte(16),
            ..nervix_execution::OperationLimits::default()
        },
        ..nervix_execution::ExecutionConfig::default()
    })
    .expect("a small bulk budget above two sections is valid")
}

/// The CPU semaphore a job a test holds runs behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CpuPlace(nervix_execution::CpuSemaphore);

impl From<nervix_execution::CpuSemaphore> for CpuPlace {
    fn from(semaphore: nervix_execution::CpuSemaphore) -> Self {
        Self(semaphore)
    }
}

impl CpuPlace {
    /// Jobs waiting for a permit, as `snapshot` reports them.
    pub(crate) fn waiting(self, snapshot: &nervix_execution::ExecutorSnapshot) -> usize {
        snapshot.semaphore(self.0).waiting
    }

    /// Run `job` behind this semaphore on `executor`.
    async fn run<T: Send + 'static>(
        self,
        executor: &Executor,
        reservation: nervix_execution::Reservation,
        job: impl FnOnce(nervix_execution::Reservation, &nervix_execution::Cancellation) -> T
        + Send
        + 'static,
    ) -> Result<T, error_stack::Report<nervix_execution::ExecutionError>> {
        executor.run_behind(self.0, reservation, job).await
    }
}

/// Exercise a program's worker contract even when its fixture has only one row.
pub(crate) fn offloaded_vm_settings() -> nervix_vm::VmSettings {
    nervix_vm::VmSettings::resolve(nervix_vm::VmSettingOverrides {
        inline_row_limit: Some(0),
        ..Default::default()
    })
    .assured("zero is a supported inline row limit")
}

pub(super) fn offloaded_route_program(
    schema: &Arc<CompiledSchema>,
    route: &str,
) -> CompiledProgramWithMaterializedInterest {
    compile_processor_output_filter_map_program(
        &named("node"),
        &[named("incoming")],
        &named("outgoing"),
        &construction(route),
        RuntimeVmSchemaPair {
            input: schema.arrow_schema(),
            input_sensitivity: VmSchemaSensitivity::default(),
            output: schema.arrow_schema(),
            output_sensitivity: VmSchemaSensitivity::default(),
        },
        None,
        RuntimeVmCompileContext {
            settings: offloaded_vm_settings(),
            available_materialized_streams: &HashMap::default(),
            available_lookups: &HashMap::default(),
            current_parametrization: &ResolvedParametrization::unparametrized(),
            udfs: None,
        },
    )
    .assured("the fixture route compiles")
    .assured("the fixture route has a program")
}

/// A default-threshold offload with one independently attached ACK share per row.
pub(crate) fn accepted_large_value_batch(acks: AckSet) -> RelayRecordBatch {
    let schema = test_schema(&[("value", nervix_models::ParseAsType::I64)]);
    let batch = schema
        .batch_from_test_rows(
            (1..=1025).map(|value| [("value".to_owned(), RuntimeValue::I64(value))]),
        )
        .assured("the large input matches its schema");
    let metadata = RecordMetadataColumns::from_rows(
        (0..1025).map(|_| crate::runtime_schema::RuntimeRecordMetadata::test()),
    );
    let mut shares = Vec::with_capacity(1025);
    acks.split_into(1025, &mut shares);
    RelayRecordBatch::from_runtime_batch(schema, None, batch, metadata, shares)
        .assured("each accepted row has its metadata and ACK share")
}

/// [`accepted_large_value_batch`]'s rows, each with 128 bytes of text beside its value, so the batch
/// is larger than a job that runs inline.
pub(crate) fn accepted_wide_value_batch(acks: AckSet) -> RelayRecordBatch {
    let schema = test_schema(&[
        ("value", nervix_models::ParseAsType::I64),
        ("padding", nervix_models::ParseAsType::String),
    ]);
    let batch = schema
        .batch_from_test_rows((1..=1025).map(|value| {
            [
                ("value".to_owned(), RuntimeValue::I64(value)),
                ("padding".to_owned(), RuntimeValue::String("p".repeat(128))),
            ]
        }))
        .assured("the wide input matches its schema");
    let metadata = RecordMetadataColumns::from_rows(
        (0..1025).map(|_| crate::runtime_schema::RuntimeRecordMetadata::test()),
    );
    let mut shares = Vec::with_capacity(1025);
    acks.split_into(1025, &mut shares);
    RelayRecordBatch::from_runtime_batch(schema, None, batch, metadata, shares)
        .assured("each accepted row has its metadata and ACK share")
}

/// Drive a production owner to charged admission with its CPU place full, then free it and finish.
/// Refusal is a completed failure; waiting retains the charge and its unchanged input.
pub(crate) async fn accepted_work_after_cpu_room<F: std::future::Future>(
    executor: &Executor,
    place: impl Into<CpuPlace>,
    future: F,
) -> F::Output {
    accepted_work_with_full_cpu_place(executor, place.into(), future, false).await
}

/// Aggregate emission reads its accumulators through an injector rather than input columns.
/// Its legitimate zero-byte VM charge cannot serve as the admission probe; its finite first poll
/// is independently red on refusal and pending on the full class.
pub(crate) async fn accepted_zero_charge_work_after_cpu_room<F: std::future::Future>(
    executor: &Executor,
    place: impl Into<CpuPlace>,
    future: F,
) -> F::Output {
    accepted_work_with_full_cpu_place(executor, place.into(), future, true).await
}

async fn accepted_work_with_full_cpu_place<F: std::future::Future>(
    executor: &Executor,
    place: CpuPlace,
    future: F,
    expect_zero_charge: bool,
) -> F::Output {
    let filled = FilledCpuPlace::fill(executor, place).await;
    let reserved =
        |snapshot: nervix_execution::ExecutorSnapshot| snapshot.relay_memory.reserved_bytes;
    let baseline = reserved(executor.snapshot());
    let mut future = std::pin::pin!(future);
    let mut first = None;
    // Drive finite projection/budget yields too: pending alone would not prove that a large
    // input reached its full class. These owners retain their charge while waiting for a place.
    for _ in 0..1024 {
        nervix_primitives::task::consume_budget().await;
        let polled = futures_util::poll!(future.as_mut());
        if expect_zero_charge {
            assert_eq!(
                reserved(executor.snapshot()),
                baseline,
                "this aggregate emission has no input columns to charge"
            );
        }
        if polled.is_ready() || reserved(executor.snapshot()) > baseline || expect_zero_charge {
            first = Some(polled);
            break;
        }
        nervix_primitives::task::yield_now().await;
    }
    filled.release().await;
    let first = first.assured("the owner reaches CPU admission within its finite projection");
    match first {
        std::task::Poll::Ready(_) => {
            panic!("accepted work completed while its CPU place had no room")
        }
        std::task::Poll::Pending => future.await,
    }
}

/// The only permit of one CPU semaphore of a [`single_worker_executor`], held with one job waiting
/// behind it, so the next job submitted behind that semaphore waits too.
pub(crate) struct FilledCpuPlace {
    release: nervix_primitives::sync::blocking::mpsc::Sender<()>,
    /// The fixture's own jobs: the one holding the place and the one waiting behind it.
    jobs: [nervix_primitives::task::JoinHandle<()>; 2],
}

impl FilledCpuPlace {
    /// Fill `place` of `executor`: one job holds its permit until the fill is released, and a
    /// second waits behind it.
    pub(crate) async fn fill(executor: &Executor, place: impl Into<CpuPlace>) -> Self {
        Self::fill_with_charge(
            executor,
            place.into(),
            nervix_execution::MemoryClass::Relay,
            0,
        )
        .await
    }

    /// The modeled semaphore requires positive acquisitions. These dummy jobs take the admission
    /// token of Bulk memory each, leaving the real branch's Relay accounting independently
    /// observable.
    #[cfg(feature = "shuttle")]
    pub(crate) async fn fill_with_bulk_charge(
        executor: &Executor,
        place: impl Into<CpuPlace>,
    ) -> Self {
        Self::fill_with_charge(
            executor,
            place.into(),
            nervix_execution::MemoryClass::Bulk,
            nervix_execution::ADMISSION_TOKEN_BYTES,
        )
        .await
    }

    async fn fill_with_charge(
        executor: &Executor,
        place: CpuPlace,
        memory: nervix_execution::MemoryClass,
        bytes: u64,
    ) -> Self {
        let (release, held) = nervix_primitives::sync::blocking::mpsc::channel::<()>();
        let (started, is_started) = nervix_primitives::sync::oneshot::channel();
        let holder = executor.clone();
        let holding = nervix_primitives::task::spawn(async move {
            let reservation = holder
                .try_reserve(memory, bytes)
                .expect("the fixture's bounded charge fits");
            place
                .run(&holder, reservation, move |_charge, _cancellation| {
                    started
                        .send(())
                        .assured("the fixture waits for its occupied place");
                    // Releasing the fill disconnects the channel, which is the release.
                    match held.recv() {
                        Ok(()) | Err(nervix_primitives::sync::blocking::mpsc::RecvError) => {}
                    }
                })
                .await
                .expect("the holding job runs once the place has room");
        });
        is_started
            .await
            .assured("the fixture's only place is occupied");
        let (queued, is_queued) = nervix_primitives::sync::oneshot::channel();
        let waiter = executor.clone();
        let waiting = nervix_primitives::task::spawn(async move {
            let reservation = waiter
                .try_reserve(memory, bytes)
                .expect("the fixture's bounded charge fits");
            let mut run =
                std::pin::pin!(place.run(&waiter, reservation, |_charge, _cancellation| ()));
            assert!(futures_util::poll!(run.as_mut()).is_pending());
            queued
                .send(())
                .assured("the fixture waits for its job behind the held place");
            run.await
                .expect("the waiting job runs once the holder leaves");
        });
        is_queued
            .await
            .assured("a fixture job waits behind the held place");
        assert_eq!(place.waiting(&executor.snapshot()), 1);
        Self {
            release,
            jobs: [holding, waiting],
        }
    }

    /// Let the held jobs finish, and return once both of the fixture's own jobs have ended. A
    /// freed permit is granted to the next waiting job, which runs once its own task does, after
    /// this returns.
    pub(crate) async fn release(self) {
        drop(self.release);
        for job in self.jobs {
            job.await
                .assured("the fixture's jobs end once the fill is released");
        }
    }
}

/// One of `choices`. The schedule picks it, so a replayed schedule meets the same one.
#[cfg(feature = "shuttle")]
pub(crate) fn picked<T: Copy>(choices: &[T]) -> T {
    use shuttle::rand::{Rng as _, thread_rng};

    choices[thread_rng().gen_range(0..choices.len())]
}

/// Lets the work a modeled drop or stop races take some turns first, in half of the schedules. Either
/// takes far fewer turns than the work it meets, so without them nearly every schedule finds that
/// work where it waited as the race began, and none finds it further on.
#[cfg(feature = "shuttle")]
pub(crate) async fn let_the_raced_work_go_on() {
    use shuttle::rand::{Rng as _, thread_rng};

    const MOST_TURNS: usize = 64;

    if thread_rng().gen_bool(0.5) {
        for _ in 0..thread_rng().gen_range(0..MOST_TURNS) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    }
}

/// Relays a test builds on its own, whose content counts in held memory no node shows.
impl super::relay_boundary::RelayConsumerFanout {
    /// A fan-out of `capacity` owner places.
    #[cfg(any(feature = "shuttle", feature = "loom"))]
    pub(super) fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self::new(capacity, &super::relay_boundary::test_held_memory())
    }
}

impl super::relay_boundary::BranchCollapseNode {
    /// A branch-collapsing node of `capacity` owner places.
    pub(super) fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self::new(capacity, &super::relay_boundary::test_held_memory())
    }
}

impl super::RelayBoundaryFanout {
    /// A direct fan-out of `capacity` owner places.
    pub(super) fn direct_with_capacity(capacity: NonZeroUsize) -> Self {
        Self::direct(capacity, &super::relay_boundary::test_held_memory())
    }

    /// A branch-collapsing fan-out of `capacity` owner places.
    pub(super) fn branch_collapse_with_capacity(capacity: NonZeroUsize) -> Self {
        Self::branch_collapse(capacity, &super::relay_boundary::test_held_memory())
    }
}
