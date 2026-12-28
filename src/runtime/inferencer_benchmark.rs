//! One inferencer branch driven through its production processor node, for owner tests and for
//! measuring the admission of a batch from `INPUTS` through the model to its routes' dispatch.
//!
//! This module only exists in tests and with the `benchmarks` feature. Its public surface exposes
//! benchmark operations instead of Nervix runtime carriers.
//!
//! Layer: harness.
//! - **Owns.** A concrete inferencer branch planned from a Model, its resource store, its output
//!   relays and their downstream receivers.
//! - **Depends on.** The production planner, branch template, processor node and ONNX fixtures.
//! - **Must not know.** Schedules, interconnect or control-plane placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "drives one inferencer branch through its production owner"
    )
)]

use std::{collections::BTreeMap, num::NonZeroUsize, path::PathBuf};

use ahash::HashMap;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckMode, Assignment, AssignmentTarget, ClusterNodeName, CreateInferencer, CreateSchema,
    DomainConfig, DomainName, DomainNodeRef, DomainPace, DomainStartPoint, DomainState,
    DomainStatus, ErrorArms, FieldName, FlushPolicy, InferencerInputSource,
    InferencerModelFingerprint, InferencerStateDeclaration, InferencerStateInitial,
    InferencerStateInitialization, InferencerStateSave, InferencerTensorDeclaration,
    InferencerTensorDimension, InferencerTensorElementType, InferencerTensorMapping,
    InferencerTensorRepresentation, InferencerTensorSchema, InferencerWorkingMemory, Model,
    ModelKind, ModelName, NodeParametrization, ParseAsType, ProcessorInputs, ProcessorOutput,
    ProcessorOutputs, RelayName, ResourceId, ResourceName, RouteConstruction, SchemaField,
    SchemaFingerprint, Timestamp, Unit,
};
use nervix_primitives::sync::{Arc, StdArc};
use tempfile::TempDir;

use super::{
    BranchRuntime, DomainRoutingSnapshot, RelayBoundaryFanout, RelayBoundaryServices,
    RelayOwnerTask, RelayPartitioning, RelayRecordBatch, RelayRuntimeFanIn, RetainedStateOpening,
    Runtime, planning,
};
use crate::{
    registry::{PlannedModel, parametrized_node_specs_from_models},
    runtime_ack::{AckRootTracker, AckSet},
    runtime_schema::{CompiledSchema, RuntimeRecordBatch, compile_schema},
};

/// What the model a fixture branch runs looks like, and how the branch's routes flush.
pub(in crate::runtime) struct InferencerFixtureModel {
    /// The file under the fixture resource's `models/` directory.
    pub(in crate::runtime) file: &'static str,
    /// What the branch's session keeps between runs.
    pub(in crate::runtime) working_memory: InferencerWorkingMemory,
    /// The input relay's fields; every `INPUTS` mapping reads one of them by its tensor's name.
    pub(in crate::runtime) input_fields: Vec<(&'static str, ParseAsType)>,
    pub(in crate::runtime) inputs: Vec<(&'static str, Vec<InferencerTensorDimension>)>,
    /// Each carried field of the state schema `carried`, the model input that reads it whole, the
    /// model output `SAVE` takes its next value from, and its fixed axes; every field starts as
    /// zeros.
    pub(in crate::runtime) state: Vec<CarriedFixtureField>,
    pub(in crate::runtime) outputs: Vec<(&'static str, Vec<InferencerTensorDimension>)>,
    /// Each route writes every output tensor to its own relay, under the tensor's name.
    pub(in crate::runtime) routes: Vec<(&'static str, FlushPolicy)>,
}

/// One carried field of a fixture inferencer: its name, the model input that reads it, the model
/// output that holds its next value, and its fixed axes.
pub(in crate::runtime) type CarriedFixtureField = (
    &'static str,
    &'static str,
    &'static str,
    Vec<InferencerTensorDimension>,
);

/// One unparametrized inferencer branch, its input relay schema, and a receiver downstream of each
/// route's relay.
pub(in crate::runtime) struct InferencerBranchFixture {
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) processor: ModelName,
    pub(in crate::runtime) input: RelayName,
    pub(in crate::runtime) input_schema: Arc<CompiledSchema>,
    pub(in crate::runtime) branch: BranchRuntime,
    pub(in crate::runtime) downstream: Vec<RelayRuntimeFanIn>,
    owners: Vec<RelayOwnerTask>,
    _store_root: TempDir,
}

fn name<T: std::str::FromStr>(text: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    text.parse()
        .assured("fixture names are fixed valid identifiers")
}

fn dense(dimensions: Vec<InferencerTensorDimension>) -> InferencerTensorSchema {
    InferencerTensorSchema {
        representation: InferencerTensorRepresentation::Dense,
        element_type: InferencerTensorElementType::F32,
        dimensions,
    }
}

fn schema(schema_name: &str, fields: Vec<(String, ParseAsType)>) -> Arc<CompiledSchema> {
    Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: name(schema_name),
        fields: fields
            .into_iter()
            .map(|(field, ty)| SchemaField {
                name: name(&field),
                ty,
                optional: false,
                sensitive: false,
            })
            .collect(),
    }))
}

fn field(text: &str) -> nervix_models::Expression {
    nervix_models::Expression::Field(nervix_models::FieldReference {
        scope: nervix_models::FieldScope::Bare,
        field: name::<FieldName>(text),
    })
}

fn input_field(text: &str) -> nervix_models::Expression {
    nervix_models::Expression::Field(nervix_models::FieldReference {
        scope: nervix_models::FieldScope::Input,
        field: name::<FieldName>(text),
    })
}

impl InferencerBranchFixture {
    /// Plan, bind and instantiate the inferencer `model` describes, as a published plan revision
    /// does, against a resource store holding the generated ONNX fixtures.
    pub(in crate::runtime) async fn new(model: InferencerFixtureModel) -> Self {
        // The fixture's runtime stands for a node's, which loaded ONNX Runtime when it started.
        crate::runtime::loaded_onnx_environment();
        let runtime = Runtime::new();
        let domain = name::<DomainName>("inference");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            DomainState {
                labels: nervix_models::EntityLabels::default(),
                id: domain.clone(),
                config: DomainConfig {
                    pace: DomainPace::Unpaced,
                },
                status: DomainStatus::Running,
                start_version: 0,
                last_start: DomainStartPoint::Resume,
                clock: None,
                stop: None,
            },
        )]));
        let resource = name::<ResourceName>("inference");
        let model_bytes = std::fs::read(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/onnx")
                .join(model.file),
        )
        .assured("the generated ONNX fixtures exist");
        let store_root = tempfile::tempdir().assured("the host can create a temporary directory");
        let store =
            crate::resource::ResourceStore::open(store_root.path(), runtime.executor().clone())
                .assured("a fresh resource store opens");
        // The model is uploaded as a session upload is: one bundle file, staged and installed.
        let mut bundle = store
            .create_bundle_stager()
            .await
            .assured("a fresh resource store opens a bundle");
        bundle
            .create_file(&PathBuf::from("models").join(model.file))
            .await
            .assured("the fixture model path is a valid bundle path");
        // Every generated ONNX fixture is a few hundred bytes, one staging chunk.
        let chunk = store
            .admit_staging_bytes(&model_bytes)
            .await
            .assured("the fixture store admits the model's bytes");
        bundle
            .write_chunk(chunk)
            .await
            .assured("the fixture bundle takes the model's bytes");
        let staged = bundle
            .finish()
            .await
            .assured("the fixture bundle builds its archive");
        store
            .install_from_archive_path(
                ResourceId::new(domain.clone(), resource.clone(), 1),
                staged.path(),
                staged.root_checksum().to_owned(),
                name::<ClusterNodeName>("node-1"),
                Timestamp::from_unix_nanos(0),
            )
            .await
            .assured("the fixture model installs");
        runtime.attach_resource_store(StdArc::new(store));

        let processor = name::<ModelName>("score");
        let input = name::<RelayName>("features");
        let input_schema = schema(
            "features",
            model
                .input_fields
                .iter()
                .map(|(field, ty)| ((*field).to_owned(), ty.clone()))
                .collect(),
        );
        let output_schema = schema(
            "scored",
            model
                .outputs
                .iter()
                .map(|(tensor, dimensions)| {
                    (
                        (*tensor).to_owned(),
                        dense(dimensions.clone()).message_type(),
                    )
                })
                .collect(),
        );
        let mut relay_schemas = HashMap::default();
        relay_schemas.insert(input.clone(), input_schema.clone());
        let mut relay_services = HashMap::default();
        let mut downstream = Vec::new();
        let mut owners = Vec::new();
        let mut routes = Vec::new();
        for (relay, flush) in &model.routes {
            let relay = name::<RelayName>(relay);
            let fanout = RelayBoundaryFanout::direct(
                NonZeroUsize::new(64).verified("a fixed nonzero capacity"),
                runtime.executor().held_memory(),
            );
            downstream.push(RelayRuntimeFanIn::new(
                fanout.runtime_consumer_receiver_for_mode(AckMode::Attached),
            ));
            let services = Arc::new(RelayBoundaryServices::new(
                fanout,
                1,
                0,
                Vec::new(),
                None,
                RelayPartitioning::Whole,
                Arc::new(AckRootTracker::default()),
            ));
            owners.push(
                runtime
                    .spawn_relay_owner_task(&domain, &relay, Unit::SINGLE, services.clone(), None)
                    .assured("a whole relay schedules its single unit"),
            );
            relay_schemas.insert(relay.clone(), output_schema.clone());
            relay_services.insert(relay.clone(), services);
            routes.push(ProcessorOutput {
                relay,
                construction: RouteConstruction {
                    assignments: model
                        .outputs
                        .iter()
                        .map(|(tensor, _)| Assignment {
                            target: AssignmentTarget::bare(name(tensor)),
                            value: field(tensor),
                        })
                        .collect(),
                    ..RouteConstruction::default()
                },
                flush_policy: Some(flush.clone()),
                error_arms: ErrorArms::NONE,
                parametrization: None,
            });
        }
        runtime.inner.domain_routings.insert(
            domain.clone(),
            StdArc::new(nervix_primitives::publication::ArcSwap::from_pointee(
                DomainRoutingSnapshot {
                    relay_schemas: relay_schemas.clone(),
                    relay_services: relay_services.clone(),
                    ..DomainRoutingSnapshot::default()
                },
            )),
        );
        let inferencer = Model::Inferencer(CreateInferencer {
            labels: Default::default(),
            name: name("score"),
            from: ProcessorInputs::single(input.clone()),
            output_routes: ProcessorOutputs { routes },
            parametrized_by: NodeParametrization::unparametrized(),
            resource,
            resource_version: 1,
            file: format!("models/{}", model.file),
            working_memory: model.working_memory,
            inputs: model
                .inputs
                .iter()
                .map(|(tensor, dimensions)| InferencerTensorMapping {
                    tensor: (*tensor).to_owned(),
                    schema: dense(dimensions.clone()),
                    source: InferencerInputSource::Expression(input_field(tensor)),
                })
                .chain(model.state.iter().map(|(field, input, _, dimensions)| {
                    InferencerTensorMapping {
                        tensor: (*input).to_owned(),
                        schema: dense(dimensions.clone()),
                        source: InferencerInputSource::State(name(field)),
                    }
                }))
                .collect(),
            state: (!model.state.is_empty()).then(|| InferencerStateDeclaration {
                schema: name("carried"),
                initialize: model
                    .state
                    .iter()
                    .map(|(field, ..)| InferencerStateInitialization {
                        field: name(field),
                        value: InferencerStateInitial::Zeros,
                    })
                    .collect(),
                save: model
                    .state
                    .iter()
                    .map(|(field, _, output, dimensions)| InferencerStateSave {
                        field: name(field),
                        output: InferencerTensorDeclaration {
                            tensor: (*output).to_owned(),
                            schema: dense(dimensions.clone()),
                        },
                    })
                    .collect(),
            }),
            output_schema: model
                .outputs
                .iter()
                .map(|(tensor, dimensions)| InferencerTensorDeclaration {
                    tensor: (*tensor).to_owned(),
                    schema: dense(dimensions.clone()),
                })
                .collect(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: nervix_models::ErrorArms::NONE,
        });
        if !model.state.is_empty() {
            // Schedule application publishes the identity a stateful branch's replicated state is
            // keyed by, with the checkpoint lineage of the owner run the schedule committed, before
            // any branch binds it; a fixture branch needs the same. Outside unit tests a branch
            // opens no state whose lineage names no committed run, so the fixture names the first.
            runtime.publish_state_assignment(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Inferencer, processor.clone()),
                super::ScheduledStateAssignment {
                    checkpoint_lineage: nervix_models::CheckpointLineage::new(1),
                    identity: super::ScheduledStateIdentity {
                        schema_fingerprint: SchemaFingerprint::from_digest([1; 32]),
                        inferencer_model: Some(InferencerModelFingerprint::from_digest([2; 32])),
                        wasm_state_generations: None,
                    },
                    checkpoint_owners: None,
                },
            );
        }
        // The state schema the plan lays the carried fields out by, one field per carried tensor.
        let carried = Model::Schema(CreateSchema {
            labels: Default::default(),
            name: name("carried"),
            fields: model
                .state
                .iter()
                .map(|(field, _, _, dimensions)| SchemaField {
                    name: name(field),
                    ty: dense(dimensions.clone()).message_type(),
                    optional: false,
                    sensitive: false,
                })
                .collect(),
        });
        let specs = parametrized_node_specs_from_models(
            std::iter::once(PlannedModel {
                kind: ModelKind::Schema,
                identifier: name("carried"),
                model: carried,
            })
            .chain(std::iter::once(PlannedModel {
                kind: ModelKind::Inferencer,
                identifier: processor.clone(),
                model: inferencer,
            })),
        );
        let spec = specs
            .processors
            .first()
            .verified("one inferencer plans one processor");
        let template =
            planning::bound_test_template(&runtime, spec, &relay_schemas, &relay_services)
                .await
                .assured("the fixture inferencer's branch template binds");
        let branch = template
            .instantiate(
                &runtime,
                &domain,
                None,
                1,
                crate::runtime::BranchWasmGeneration::Recorded,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .assured("the fixture inferencer branch instantiates")
            .into_inner();
        Self {
            runtime,
            processor,
            input,
            input_schema,
            branch,
            downstream,
            owners,
            _store_root: store_root,
        }
    }

    /// A batch of the input relay whose fields are all `F32` pairs: `columns` names each field
    /// with its pairs in row order, and every row carries the acknowledgement `acks` makes.
    pub(in crate::runtime) fn pairs_batch(
        &self,
        columns: Vec<(&'static str, Vec<[f32; 2]>)>,
        mut acks: impl FnMut() -> AckSet,
    ) -> RelayRecordBatch {
        let arrow_schema = self.input_schema.arrow_schema();
        let mut arrays = Vec::with_capacity(columns.len());
        let mut rows = 0;
        for (field, pairs) in columns {
            let index = arrow_schema
                .index_of(field)
                .assured("fixture columns name input relay fields");
            let arrow_schema::DataType::FixedSizeList(item, length) =
                arrow_schema.field(index).data_type()
            else {
                panic!("fixture input field '{field}' is not an F32 pair");
            };
            rows = pairs.len();
            let values = pairs.into_iter().flatten().collect::<Vec<_>>();
            let array: arrow_array::ArrayRef = StdArc::new(
                arrow_array::FixedSizeListArray::try_new(
                    item.clone(),
                    *length,
                    StdArc::new(arrow_array::Float32Array::from(values)),
                    None,
                )
                .assured("fixture pairs form a fixed-size list"),
            );
            arrays.push(array);
        }
        let record_batch = arrow_array::RecordBatch::try_new(arrow_schema.clone(), arrays)
            .assured("fixture columns follow the input relay schema");
        let batch = RuntimeRecordBatch::from_record_batch(arrow_schema, record_batch)
            .assured("fixture batches carry the exact input relay schema");
        RelayRecordBatch::from_runtime_batch(
            self.input_schema.clone(),
            None,
            batch,
            super::RecordMetadataColumns::from_ingestion_nanos(vec![0; rows]),
            (0..rows).map(|_| acks()).collect::<Vec<_>>(),
        )
        .assured("fixture batches carry one acknowledgement per row")
    }

    /// Admit `batch` into the branch's inferencer, as its branch task does. Owner tests drain the
    /// routes themselves afterwards; the benchmark drains while it admits.
    #[cfg(test)]
    pub(in crate::runtime) async fn admit(&mut self, batch: RelayRecordBatch) {
        self.branch
            .execute_processor_input(&self.processor, &self.input, batch)
            .await;
    }

    pub(in crate::runtime) async fn stop(self) {
        let Self {
            runtime, owners, ..
        } = self;
        // Each relay owner stops as the runtime stops its relay owners when a domain stops.
        let wait = runtime.graceful_task_stop();
        for owner in owners {
            owner
                .stop(wait)
                .await
                .assured("the fixture relay owner stops");
        }
        // The relay owners ran on this runtime's services, so it ends after them.
        drop(runtime);
    }
}

/// The model shape one measurement exercises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InferencerBenchmarkCase {
    /// A per-message model without `STATE`: `simple_score`, two features to one score.
    OneByOne,
    /// A model whose tensors declare `BATCH`: `batch_score`, one call for the whole batch.
    Batched,
    /// A per-message model that carries `STATE`: `running_sum`.
    Stateful,
    /// The model of [`Self::OneByOne`] in a session that retains its working memory, whose pool is
    /// counted as it grows.
    OneByOneRetained,
}

/// One inferencer branch whose single `FLUSH IMMEDIATE` route is drained after every admitted
/// batch, so each measurement covers `INPUTS`, the model, output construction and dispatch.
pub struct InferencerBenchmark {
    fixture: InferencerBranchFixture,
    batch: RelayRecordBatch,
    rows: u64,
}

impl InferencerBenchmark {
    pub async fn new(case: InferencerBenchmarkCase, rows: NonZeroUsize) -> Self {
        let pair = || ParseAsType::Array {
            element: Box::new(ParseAsType::F32),
            len: std::num::NonZeroU32::new(2).verified("a pair has two elements"),
        };
        let fixed = |size: u32| {
            InferencerTensorDimension::Fixed(
                std::num::NonZeroU32::new(size).verified("fixture axes are positive"),
            )
        };
        let routes = vec![("scored", FlushPolicy::Immediate)];
        let working_memory = match case {
            InferencerBenchmarkCase::OneByOneRetained => InferencerWorkingMemory::Retained,
            InferencerBenchmarkCase::OneByOne
            | InferencerBenchmarkCase::Batched
            | InferencerBenchmarkCase::Stateful => InferencerWorkingMemory::Released,
        };
        let model = match case {
            InferencerBenchmarkCase::OneByOne | InferencerBenchmarkCase::OneByOneRetained => {
                InferencerFixtureModel {
                    file: "simple_score.onnx",
                    working_memory,
                    input_fields: vec![("features", pair())],
                    inputs: vec![("features", vec![fixed(2)])],
                    state: Vec::new(),
                    outputs: vec![("score", vec![fixed(1)])],
                    routes,
                }
            }
            InferencerBenchmarkCase::Batched => InferencerFixtureModel {
                file: "batch_score.onnx",
                working_memory,
                input_fields: vec![("features", pair()), ("mask", pair())],
                inputs: vec![
                    ("features", vec![InferencerTensorDimension::Batch, fixed(2)]),
                    ("mask", vec![InferencerTensorDimension::Batch, fixed(2)]),
                ],
                state: Vec::new(),
                outputs: vec![("scores", vec![InferencerTensorDimension::Batch, fixed(2)])],
                routes,
            },
            InferencerBenchmarkCase::Stateful => InferencerFixtureModel {
                file: "running_sum.onnx",
                working_memory,
                input_fields: vec![("features", pair())],
                inputs: vec![("features", vec![fixed(2)])],
                state: vec![("total", "state_in", "state_out", vec![fixed(2)])],
                outputs: vec![("score", vec![fixed(1)])],
                routes,
            },
        };
        let fixture = InferencerBranchFixture::new(model).await;
        let mut pairs = Vec::with_capacity(rows.get());
        for row in 0..rows.get() {
            let value = f32::from(u16::try_from(row % 1024).verified("a bounded row index"));
            pairs.push([value, 1.0]);
        }
        let mut columns = vec![("features", pairs.clone())];
        if case == InferencerBenchmarkCase::Batched {
            columns.push(("mask", pairs));
        }
        let batch = fixture.pairs_batch(columns, AckSet::empty);
        Self {
            fixture,
            batch,
            rows: u64::try_from(rows.get()).assured("a benchmark batch size fits u64"),
        }
    }

    /// Admit one batch and wait until its route has dispatched every row; answers the rows
    /// delivered. The route's relay is drained while the batch is admitted, as its downstream
    /// would drain it, so a relay with fewer places than the batch has dispatches never stalls it.
    pub async fn admit(&mut self) -> u64 {
        let fixture = &mut self.fixture;
        let admission = fixture.branch.execute_processor_input(
            &fixture.processor,
            &fixture.input,
            self.batch.clone(),
        );
        let route = &mut fixture.downstream[0];
        let rows = self.rows;
        let drain = async move {
            let mut delivered = 0;
            while delivered < rows {
                nervix_primitives::task::consume_budget().await;
                let batch = route.recv().await.assured("the benchmark relay stays open");
                delivered += batch.message_count();
                batch.ack_success();
            }
            delivered
        };
        let ((), delivered) = futures_util::future::join(admission, drain).await;
        delivered
    }

    pub async fn stop(self) {
        self.fixture.stop().await;
    }
}

/// Which load of a model one measurement makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InferencerLoadCase {
    /// The first branch of a model on a node, whose load loads the node's session of the model.
    First,
    /// A later branch of a model whose session the node already holds, which binds to it.
    Later,
}

/// Branches of `table_score`, whose model holds a 4 MiB table, bound to its session as a branch's
/// first batch binds it, for measuring what that batch waits for.
pub struct InferencerLoadBenchmark {
    runtime: Runtime,
    prepared: Arc<super::inferencer::PreparedInference>,
    identity: super::inferencer::ModelIdentity,
    path: PathBuf,
    metrics: crate::metrics::InferencerStateMetrics,
    /// The node's sessions, which `_retained` keeps the table model's session in.
    models: super::inferencer::LoadedModels,
    _retained: super::inferencer::InferenceSession,
    /// A node that holds no session of the table model, as a first load finds it.
    unloaded: super::inferencer::LoadedModels,
}

impl InferencerLoadBenchmark {
    pub async fn new() -> Self {
        // The fixture's runtime stands for a node's, which loaded ONNX Runtime when it started.
        crate::runtime::loaded_onnx_environment();
        let runtime = Runtime::new();
        let fixed = |size: u32| {
            InferencerTensorDimension::Fixed(
                std::num::NonZeroU32::new(size).verified("fixture axes are positive"),
            )
        };
        let inputs = [crate::registry::InferencerMessageInputPlan {
            tensor: "features".to_string(),
            schema: dense(vec![fixed(2)]),
            // A load reads no message, so nothing evaluates the mapping.
            expression: nervix_models::Expression::Literal(nervix_models::Literal::Null),
        }];
        let outputs = [InferencerTensorDeclaration {
            tensor: "score".to_string(),
            schema: dense(vec![fixed(1)]),
        }];
        let prepared = super::inferencer::PreparedInference::prepare(
            runtime.executor(),
            super::inferencer::PreparedInferenceInit {
                inputs: &inputs,
                outputs: &outputs,
                mode: nervix_models::InferencerExecutionMode::PerMessage,
                working_memory: InferencerWorkingMemory::Released,
                state: None,
                udfs: None,
                vm_settings: nervix_vm::VmSettings::default(),
            },
        )
        .await
        .assured("the table model's definition prepares");
        let prepared = Arc::new(prepared);
        let domain: DomainName = name("benchmark");
        let identity = super::inferencer::ModelIdentity {
            resource: ResourceId::new(domain.clone(), name("inference"), 1),
            file: "models/table_score.onnx".to_string(),
        };
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/onnx")
            .join("table_score.onnx");
        let metrics = runtime.inner.metrics.inferencer_state_metrics(
            &domain,
            &name("scoring"),
            Unit::SINGLE,
            None,
        );
        let models = super::inferencer::LoadedModels::new(runtime.executor().held_memory());
        let mut retained = super::inferencer::InferenceSession::new(None, metrics.clone());
        retained
            .load(runtime.executor(), &models, &identity, &path, &prepared)
            .await
            .assured("`just generate-test-onnx` wrote the table model");
        let unloaded = super::inferencer::LoadedModels::new(runtime.executor().held_memory());
        Self {
            runtime,
            prepared,
            identity,
            path,
            metrics,
            models,
            _retained: retained,
            unloaded,
        }
    }

    /// Binds one branch as `case` says and ends it. The first branch of a model loads the node's
    /// session of it, which its end releases again; a later branch leaves the session the fixture
    /// keeps.
    pub async fn load(&self, case: InferencerLoadCase) {
        let models = match case {
            InferencerLoadCase::First => &self.unloaded,
            InferencerLoadCase::Later => &self.models,
        };
        let mut session = super::inferencer::InferenceSession::new(None, self.metrics.clone());
        session
            .load(
                self.runtime.executor(),
                models,
                &self.identity,
                &self.path,
                &self.prepared,
            )
            .await
            .assured("the table model loads");
        drop(session);
    }
}
