//! Direct evidence for a branch's use of its node's inference session.
//!
//! Layer: test harness.
//! Owns: the data-path permits and waiting admission of model loads and runs, the one session a
//! node loads of a model for every branch and its count, retention of a branch's use across
//! abandoned waits, the definition changes that make a branch bind its model again, row refusal and
//! state atomicity, batched grouping and arrival order, chunking by working set, and the projection
//! of native diagnostics.
//! Depends on: the production session owner and the generated ONNX fixtures.
//! Must not know: graph scheduling, routes or registry implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the branch's native session and its model runs"
    )
)]

use std::num::{NonZeroU32, NonZeroUsize};

use arrow_array::{Array as _, FixedSizeListArray, Float32Array, ListArray};
use nervix_execution::{ExecutionConfig, Executor, HeldAccount, HeldMemory};
use nervix_models::{
    Expression, HeldMemoryHolder, InferencerStateInitial, InferencerTensorDimension,
    InferencerTensorElementType, InferencerTensorRepresentation, InferencerTensorSchema, Literal,
    ResourceId,
};
use ordered_float::OrderedFloat;

use super::*;
use crate::{
    registry::InferencerStatePortPlan,
    runtime::{
        FilledCpuPlace, RuntimeState, RuntimeStatePlacement,
        inferencer_state::ReplicatedInferencerState, published_generation::PublishedGenerations,
        single_worker_executor,
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

fn dense(dimensions: Vec<InferencerTensorDimension>) -> InferencerTensorSchema {
    InferencerTensorSchema {
        representation: InferencerTensorRepresentation::Dense,
        element_type: InferencerTensorElementType::F32,
        dimensions,
    }
}

fn fixed(size: u32) -> InferencerTensorDimension {
    InferencerTensorDimension::Fixed(NonZeroU32::new(size).expect("test axes are positive"))
}

fn port(name: &str, dimensions: Vec<InferencerTensorDimension>) -> InferencerMessageInputPlan {
    InferencerMessageInputPlan {
        tensor: name.to_owned(),
        schema: dense(dimensions),
        expression: Expression::Literal(Literal::Null),
    }
}

fn output(name: &str, dimensions: Vec<InferencerTensorDimension>) -> InferencerTensorDeclaration {
    InferencerTensorDeclaration {
        tensor: name.to_owned(),
        schema: dense(dimensions),
    }
}

fn model(file: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/onnx")
        .join(file)
}

/// The identity a branch loads `file` under: one file of one resource version.
fn identity(file: &str) -> ModelIdentity {
    ModelIdentity {
        resource: ResourceId::new(
            "inference".parse().assured("the test domain is valid"),
            "models".parse().assured("the test resource is valid"),
            1,
        ),
        file: file.to_owned(),
    }
}

/// What the node holds on `holder`'s line now.
fn held(executor: &Executor, holder: HeldMemoryHolder) -> u64 {
    executor
        .held_memory()
        .report()
        .bytes_of(holder)
        .assured("the report has a line for every holder")
}

const MIB: u64 = 1024 * 1024;

fn f32s(values: &[f32]) -> RuntimeValue {
    RuntimeValue::Array(
        values
            .iter()
            .map(|value| RuntimeValue::F32(OrderedFloat(*value)))
            .collect(),
    )
}

fn sequence(rows: &[[f32; 2]]) -> RuntimeValue {
    RuntimeValue::Vec(rows.iter().map(|row| f32s(row)).collect())
}

/// One mapped batch whose rows carry the named port values, in order.
fn mapped(rows: Vec<Vec<(&str, RuntimeValue)>>) -> RuntimeRecordBatch {
    let rows = rows
        .into_iter()
        .map(|row| {
            test_runtime_row(
                row.into_iter()
                    .map(|(name, value)| (name.to_owned(), value)),
            )
        })
        .collect::<Vec<_>>();
    let schema = rows[0].batch().schema();
    RuntimeRecordBatch::from_rows(schema, rows.iter()).expect("the test rows share one schema")
}

/// The F32 values of `row` of a fixed or dynamic output column, flattened.
fn output_values(batch: &RuntimeRecordBatch, column: usize, row: usize) -> Vec<f32> {
    let mut current = batch.batch().column(column).slice(row, 1);
    loop {
        if let Some(fixed) = current.as_any().downcast_ref::<FixedSizeListArray>() {
            let start = usize::try_from(fixed.value_offset(0)).expect("nonnegative offset");
            let length = usize::try_from(fixed.value_length()).expect("nonnegative length");
            current = fixed.values().slice(start, current.len() * length);
            continue;
        }
        if let Some(list) = current.as_any().downcast_ref::<ListArray>() {
            let offsets = list.value_offsets();
            let start = usize::try_from(offsets[0]).expect("nonnegative offset");
            let end = usize::try_from(offsets[offsets.len() - 1]).expect("nonnegative offset");
            current = list.values().slice(start, end - start);
            continue;
        }
        let leaves = current
            .as_any()
            .downcast_ref::<Float32Array>()
            .expect("tensor leaves are F32");
        return leaves.values().to_vec();
    }
}

async fn prepared(
    executor: &Executor,
    inputs: Vec<InferencerMessageInputPlan>,
    outputs: Vec<InferencerTensorDeclaration>,
    mode: InferencerExecutionMode,
    state: Option<&InferencerStatePlan>,
) -> Arc<PreparedInference> {
    prepared_keeping(
        executor,
        inputs,
        outputs,
        mode,
        state,
        nervix_models::InferencerWorkingMemory::Released,
    )
    .await
}

/// A definition whose session keeps `working_memory`.
async fn prepared_keeping(
    executor: &Executor,
    inputs: Vec<InferencerMessageInputPlan>,
    outputs: Vec<InferencerTensorDeclaration>,
    mode: InferencerExecutionMode,
    state: Option<&InferencerStatePlan>,
    working_memory: nervix_models::InferencerWorkingMemory,
) -> Arc<PreparedInference> {
    // The test stands for a node that loaded ONNX Runtime when it started.
    crate::runtime::loaded_onnx_environment();
    Arc::new(
        PreparedInference::prepare(
            executor,
            PreparedInferenceInit {
                inputs: &inputs,
                outputs: &outputs,
                mode,
                working_memory,
                state,
                udfs: None,
                vm_settings: nervix_vm::VmSettings::default(),
            },
        )
        .await
        .expect("the test definition prepares"),
    )
}

fn running_state() -> InferencerStatePlan {
    InferencerStatePlan {
        bindings: vec![InferencerStatePortPlan {
            field: nervix_models::FieldName::parse("total").assured("a fixture field"),
            sensitive: false,
            input: "state_in".to_owned(),
            output: "state_out".to_owned(),
            schema: dense(vec![fixed(2)]),
            elements: 2,
            initial: InferencerStateInitial::Zeros,
        }],
        bytes_per_branch: 8,
    }
}

/// An unpublished, unreplicated publication for one unparametrized test inferencer.
fn publication() -> Arc<ReplicatedInferencerState> {
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: nervix_models::DomainName::parse("inference").assured("a valid domain"),
        state: RuntimeState::Inferencer {
            schema: nervix_models::SchemaFingerprint::from_digest([7; 32]),
            model: nervix_models::InferencerModelFingerprint::from_digest([9; 32]),
        },
        kind: nervix_models::ModelKind::Inferencer,
        identifier: nervix_models::ModelName::parse("running").assured("a valid model name"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    Arc::new(ReplicatedInferencerState::from_generations(
        placement,
        PublishedGenerations::restored(0, None),
    ))
}

fn state_metrics() -> crate::metrics::InferencerStateMetrics {
    let metrics = crate::metrics::RuntimeMetrics::default();
    let domain = "inference_tests"
        .parse()
        .assured("the test domain is valid");
    let name = "scoring".parse().assured("the test inferencer is valid");
    metrics.inferencer_state_metrics(&domain, &name, nervix_models::Unit::SINGLE, None)
}

/// A branch session over the checked running sum, carrying its `STATE` from the initial zeros.
async fn checked_running(executor: &Executor) -> (Arc<PreparedInference>, InferenceSession) {
    let state = running_state();
    let prepared = prepared(
        executor,
        vec![port("features", vec![fixed(2)])],
        vec![output("score", vec![fixed(1)])],
        InferencerExecutionMode::PerMessage,
        Some(&state),
    )
    .await;
    let publication = publication();
    let carried = CarriedState::restore(
        publication,
        prepared
            .state
            .as_ref()
            .verified("the definition carries STATE"),
        1,
        1024,
        state_metrics(),
    );
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("checked_running_sum.onnx");
    let mut session = InferenceSession::new(Some(carried), state_metrics());
    session
        .load(
            executor,
            &models,
            &model_identity,
            &model("checked_running_sum.onnx"),
            &prepared,
        )
        .await
        .expect("the checked running sum loads");
    (prepared, session)
}

fn features(rows: &[[f32; 2]]) -> RuntimeRecordBatch {
    mapped(
        rows.iter()
            .map(|row| vec![("features", f32s(row))])
            .collect(),
    )
}

fn carried_values(session: &InferenceSession) -> Vec<f32> {
    let generation = session
        .carried()
        .verified("the session carries STATE")
        .generation();
    let (_, values) = generation.tensor(0).expect("the carried F32 tensor");
    values.to_vec()
}

#[nervix_primitives::test]
async fn a_model_loads_and_runs_behind_the_data_path_semaphore() {
    let executor = Executor::default();
    let matrix = vec![fixed(2), fixed(3)];
    let prepared = prepared(
        &executor,
        vec![port("matrix", matrix.clone())],
        vec![output("transformed", matrix)],
        InferencerExecutionMode::PerMessage,
        None,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("matrix_identity.onnx");
    let mut session = InferenceSession::new(None, state_metrics());
    session
        .load(
            &executor,
            &models,
            &model_identity,
            &model("matrix_identity.onnx"),
            &prepared,
        )
        .await
        .expect("the identity model loads");
    assert_eq!(executor.snapshot().data_path.completed, 1);

    let matrix = RuntimeValue::Array(vec![f32s(&[1.0, 2.0, 3.0]), f32s(&[4.0, 5.0, 6.0])]);
    let run = session
        .run(
            &executor,
            &prepared,
            &mapped(vec![vec![("matrix", matrix)]]),
        )
        .await;

    assert_eq!(run.accepted, vec![0]);
    assert!(run.refused.is_empty() && run.failed.is_empty());
    let outputs = run.outputs.expect("the accepted message has outputs");
    assert_eq!(
        output_values(&outputs, 0, 0),
        vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    );
    let snapshot = executor.snapshot();
    // One job loaded the session and one ran the model.
    let data_path = snapshot.semaphore(CpuSemaphore::DataPath);
    assert_eq!(data_path.admitted, 2);
    assert_eq!(data_path.completed, 2);
    assert_eq!(snapshot.commands_memory.reserved_bytes, 0);
    // The model run's working reservation is gone; only the loaded session stays in the total.
    assert_eq!(
        snapshot.data.total_bytes,
        executor
            .held_memory()
            .report()
            .bytes_of(HeldMemoryHolder::Sessions)
            .expect("the sessions line is reported")
    );
    drop(session);
    assert_eq!(executor.snapshot().data.total_bytes, 0);
}

/// The identity model's definition, whose sessions keep `working_memory`.
async fn identity_keeping(
    executor: &Executor,
    working_memory: nervix_models::InferencerWorkingMemory,
) -> PreparedInference {
    crate::runtime::loaded_onnx_environment();
    let matrix = vec![fixed(2), fixed(3)];
    PreparedInference::prepare(
        executor,
        PreparedInferenceInit {
            inputs: &[port("matrix", matrix.clone())],
            outputs: &[output("transformed", matrix)],
            mode: InferencerExecutionMode::PerMessage,
            working_memory,
            state: None,
            udfs: None,
            vm_settings: nervix_vm::VmSettings::default(),
        },
    )
    .await
    .expect("the identity definition prepares")
}

#[nervix_primitives::test]
async fn a_definition_that_changes_only_its_working_memory_is_another_binding() {
    let executor = Executor::default();
    let released =
        identity_keeping(&executor, nervix_models::InferencerWorkingMemory::Released).await;
    let released_again =
        identity_keeping(&executor, nervix_models::InferencerWorkingMemory::Released).await;
    let retained =
        identity_keeping(&executor, nervix_models::InferencerWorkingMemory::Retained).await;
    // The same policy is the same binding, so a branch keeps the session it loaded.
    assert!(released.same_binding(&released_again));
    // Another policy is another binding, so every branch loads its model again, into a session
    // that keeps the new working memory, rather than keeping the session built for the old one.
    assert!(!released.same_binding(&retained));
    assert!(!retained.same_binding(&released));
}

#[nervix_primitives::test]
async fn one_admitted_job_runs_every_message_of_a_batch_one_at_a_time() {
    let executor = Executor::default();
    let prepared = prepared(
        &executor,
        vec![port("features", vec![fixed(2)])],
        vec![output("score", vec![fixed(1)])],
        InferencerExecutionMode::PerMessage,
        None,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("simple_score.onnx");
    let mut session = InferenceSession::new(None, state_metrics());
    session
        .load(
            &executor,
            &models,
            &model_identity,
            &model("simple_score.onnx"),
            &prepared,
        )
        .await
        .expect("the per-message model loads");
    let loaded = executor
        .snapshot()
        .semaphore(CpuSemaphore::DataPath)
        .completed;
    let run = session
        .run(
            &executor,
            &prepared,
            &features(&[[1.0, 0.0], [0.0, 1.0], [2.0, 1.0]]),
        )
        .await;
    assert_eq!(run.accepted, vec![0, 1, 2]);
    let outputs = run.outputs.expect("three accepted messages");
    assert_eq!(output_values(&outputs, 0, 0), vec![0.875]);
    assert_eq!(output_values(&outputs, 0, 1), vec![-0.375]);
    assert_eq!(output_values(&outputs, 0, 2), vec![1.125]);
    assert_eq!(
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .completed
            - loaded,
        1
    );
}

#[nervix_primitives::test]
async fn an_accepted_run_waits_for_a_data_path_permit_and_keeps_its_rows() {
    let executor = single_worker_executor();
    let prepared = prepared(
        &executor,
        vec![port("features", vec![fixed(2)])],
        vec![output("score", vec![fixed(1)])],
        InferencerExecutionMode::PerMessage,
        None,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("simple_score.onnx");
    let mut session = InferenceSession::new(None, state_metrics());
    session
        .load(
            &executor,
            &models,
            &model_identity,
            &model("simple_score.onnx"),
            &prepared,
        )
        .await
        .expect("the per-message model loads");
    let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
    let batch = features(&[[1.0, 0.0]]);
    let mut run = Box::pin(session.run(&executor, &prepared, &batch));
    assert!(
        futures_util::poll!(run.as_mut()).is_pending(),
        "an accepted model run waits without becoming an inference failure"
    );
    filled.release().await;
    let run = run.await;
    assert_eq!(run.accepted, vec![0]);
}

/// A session load is accepted work: with every data-path permit held, the first batch's load waits
/// for one instead of failing, and the session is loaded once a permit frees.
#[nervix_primitives::test]
async fn the_first_batch_waits_for_a_data_path_permit_to_load_its_session() {
    let executor = single_worker_executor();
    let prepared = prepared(
        &executor,
        vec![port("features", vec![fixed(2)])],
        vec![output("score", vec![fixed(1)])],
        InferencerExecutionMode::PerMessage,
        None,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("simple_score.onnx");
    let mut session = InferenceSession::new(None, state_metrics());
    let path = model("simple_score.onnx");
    let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
    {
        let mut loading =
            std::pin::pin!(session.load(&executor, &models, &model_identity, &path, &prepared));
        while executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .waiting
            < 2
        {
            nervix_primitives::task::consume_budget().await;
            assert!(
                futures_util::poll!(loading.as_mut()).is_pending(),
                "the load waits for a data-path permit instead of failing"
            );
            nervix_primitives::task::yield_now().await;
        }
        filled.release().await;
        loading
            .await
            .assured("the retained batch's session loads once a permit frees");
    }
    assert!(!session.needs_load());
}

/// The table model's definition, scoring two features.
async fn table_scoring(executor: &Executor) -> Arc<PreparedInference> {
    prepared(
        executor,
        vec![port("features", vec![fixed(2)])],
        vec![output("score", vec![fixed(1)])],
        InferencerExecutionMode::PerMessage,
        None,
    )
    .await
}

/// Every branch of one model on a node runs the node's one session of it: the first branch loads
/// it, a later one binds to it without a load, the session counts once on the node's line for
/// sessions and once in the unit's figures, and it leaves with the last branch that runs it.
#[nervix_primitives::test]
async fn branches_of_one_model_run_the_nodes_one_session_of_it_and_count_it_once() {
    let executor = Executor::default();
    let prepared = table_scoring(&executor).await;
    let models = LoadedModels::new(executor.held_memory());
    let unit = state_metrics();
    let model_identity = identity("table_score.onnx");
    let path = model("table_score.onnx");
    let mut first = InferenceSession::new(None, unit.clone());
    first
        .load(&executor, &models, &model_identity, &path, &prepared)
        .await
        .assured("the table model loads");
    // The fixture's 4 MiB table, with the session's graph and kernels.
    let session = held(&executor, HeldMemoryHolder::Sessions);
    assert!(
        (4 * MIB..5 * MIB).contains(&session),
        "the session holds {session} bytes"
    );
    let loads = executor
        .snapshot()
        .semaphore(CpuSemaphore::DataPath)
        .completed;
    let mut second = InferenceSession::new(None, unit.clone());
    second
        .load(&executor, &models, &model_identity, &path, &prepared)
        .await
        .assured("a second branch binds to the table model's session");
    assert_eq!(
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .completed,
        loads,
        "a later branch loads nothing"
    );
    assert_eq!(held(&executor, HeldMemoryHolder::Sessions), session);
    let totals = unit.session_totals();
    assert_eq!((totals.sessions, totals.bytes), (1, session));
    for branch in [&mut first, &mut second] {
        let run = branch
            .run(&executor, &prepared, &features(&[[3.0, 30.0]]))
            .await;
        assert_eq!(run.accepted, vec![0]);
        let outputs = run.outputs.assured("the accepted message has outputs");
        assert_eq!(output_values(&outputs, 0, 0), vec![66.0]);
    }
    drop(first);
    assert_eq!(held(&executor, HeldMemoryHolder::Sessions), session);
    assert_eq!(unit.session_totals().bytes, session);
    drop(second);
    assert_eq!(held(&executor, HeldMemoryHolder::Sessions), 0);
    let totals = unit.session_totals();
    assert_eq!((totals.sessions, totals.bytes), (0, 0));
}

/// Two first branches of a model at once load it once: the second waits for the first's load and
/// then runs the session it left.
#[nervix_primitives::test]
async fn concurrent_first_branches_of_a_model_load_it_once() {
    let executor = Executor::default();
    let prepared = table_scoring(&executor).await;
    let models = LoadedModels::new(executor.held_memory());
    let unit = state_metrics();
    let model_identity = identity("table_score.onnx");
    let path = model("table_score.onnx");
    let mut first = InferenceSession::new(None, unit.clone());
    let mut second = InferenceSession::new(None, unit.clone());
    let (one, two) = futures_util::join!(
        first.load(&executor, &models, &model_identity, &path, &prepared),
        second.load(&executor, &models, &model_identity, &path, &prepared),
    );
    one.assured("the first branch loads the session");
    two.assured("the second branch binds to it");
    assert_eq!(
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .completed,
        1,
        "one load serves both branches"
    );
    let session = held(&executor, HeldMemoryHolder::Sessions);
    assert!(
        (4 * MIB..5 * MIB).contains(&session),
        "one session holds {session} bytes"
    );
    assert_eq!(unit.session_totals().sessions, 1);
    assert_eq!(unit.session_totals().bytes, session);
}

/// A model whose branches keep different working memory has a session for each, since ONNX Runtime
/// configures the two apart.
#[nervix_primitives::test]
async fn branches_that_keep_different_working_memory_run_sessions_of_their_own() {
    let executor = Executor::default();
    let released = table_scoring(&executor).await;
    let retained = prepared_keeping(
        &executor,
        vec![port("features", vec![fixed(2)])],
        vec![output("score", vec![fixed(1)])],
        InferencerExecutionMode::PerMessage,
        None,
        nervix_models::InferencerWorkingMemory::Retained,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let unit = state_metrics();
    let model_identity = identity("table_score.onnx");
    let path = model("table_score.onnx");
    let mut first = InferenceSession::new(None, unit.clone());
    first
        .load(&executor, &models, &model_identity, &path, &released)
        .await
        .assured("the released session loads");
    let mut second = InferenceSession::new(None, unit.clone());
    second
        .load(&executor, &models, &model_identity, &path, &retained)
        .await
        .assured("the retained session loads");
    assert_eq!(
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .completed,
        2
    );
    let sessions = held(&executor, HeldMemoryHolder::Sessions);
    assert!(
        (8 * MIB..10 * MIB).contains(&sessions),
        "two sessions hold {sessions} bytes"
    );
    assert_eq!(unit.session_totals().sessions, 2);
}

/// Branches run their node's one session of a model at the same time, each on a data-path permit of
/// its own, and each gets its own answers. The session keeps its working memory, so each branch's
/// job reads its pool as it ends, in whatever order, and the count settles on what the pool took.
#[nervix_primitives::test]
async fn branches_run_their_one_session_at_the_same_time() {
    let executor = Executor::default();
    let prepared = prepared_keeping(
        &executor,
        vec![port("features", vec![fixed(2)])],
        vec![output("score", vec![fixed(1)])],
        InferencerExecutionMode::PerMessage,
        None,
        nervix_models::InferencerWorkingMemory::Retained,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let unit = state_metrics();
    let model_identity = identity("table_score.onnx");
    let path = model("table_score.onnx");
    let mut branches = Vec::new();
    for _ in 0..4 {
        let mut branch = InferenceSession::new(None, unit.clone());
        branch
            .load(&executor, &models, &model_identity, &path, &prepared)
            .await
            .assured("each branch binds to the table model's session");
        branches.push(branch);
    }
    let batches: Vec<_> = (0..4_u8)
        .map(|branch| {
            let feature = f32::from(branch);
            features(&[[feature, 10.0 * feature], [feature + 1.0, 0.0]])
        })
        .collect();
    let mut runs = Vec::new();
    for (branch, batch) in branches.iter_mut().zip(&batches) {
        runs.push(branch.run(&executor, &prepared, batch));
    }
    let runs = futures_util::future::join_all(runs).await;
    for (index, run) in runs.into_iter().enumerate() {
        let feature = f32::from(u8::try_from(index).assured("four branches"));
        assert_eq!(run.accepted, vec![0, 1]);
        let outputs = run.outputs.assured("the accepted messages have outputs");
        assert_eq!(
            output_values(&outputs, 0, 0),
            vec![2.0 * (feature + 10.0 * feature)]
        );
        assert_eq!(output_values(&outputs, 0, 1), vec![2.0 * (feature + 1.0)]);
    }
    let session = held(&executor, HeldMemoryHolder::Sessions);
    assert!(
        session >= 4 * MIB + 4 * MIB,
        "the session holds the table and at least one run's matrix: {session} bytes"
    );
    assert_eq!(unit.session_totals().bytes, session);
}

/// The state a session that keeps its working memory returns to a branch lives in the session's
/// pool, which counts it in the node's total: the branch's state counts on the state line alone,
/// so the total counts the tensors once. The session belongs to the whole domain, and the state in
/// its pool with it, so the unit that runs the model never shows the tensors a second time.
#[nervix_primitives::test]
async fn a_retained_sessions_carried_state_counts_once_in_the_nodes_total() {
    let node = Executor::default();
    let of_models = node.held_memory().open_account();
    let of_unit = node.held_memory().open_account();
    let executor = node.counting_for(&of_unit);
    let state = running_state();
    let prepared = prepared_keeping(
        &executor,
        vec![port("features", vec![fixed(2)])],
        vec![output("score", vec![fixed(1)])],
        InferencerExecutionMode::PerMessage,
        Some(&state),
        nervix_models::InferencerWorkingMemory::Retained,
    )
    .await;
    let carried = CarriedState::restore(
        publication(),
        prepared
            .state
            .as_ref()
            .verified("the definition carries STATE"),
        1,
        1024,
        state_metrics(),
    );
    let models = LoadedModels::new(&of_models);
    let mut session = InferenceSession::new(Some(carried), state_metrics());
    session
        .load(
            &executor,
            &models,
            &identity("checked_running_sum.onnx"),
            &model("checked_running_sum.onnx"),
            &prepared,
        )
        .await
        .assured("the checked running sum loads");
    let run = session
        .run(&executor, &prepared, &features(&[[1.0, 2.0]]))
        .await;
    assert!(run.advanced, "the accepted message advanced the state");
    assert_eq!(held(&executor, HeldMemoryHolder::State), 8);
    let session_bytes = held(&executor, HeldMemoryHolder::Sessions);
    assert_eq!(
        executor.held_memory().report().total_bytes,
        session_bytes,
        "the total counts the session, whose pool holds the state, and nothing beside it"
    );
    let account = |memory: &HeldMemory| {
        memory
            .account()
            .assured("the test opened both of the accounts it asks for")
    };
    assert_eq!(
        account(&of_models),
        HeldAccount {
            own_bytes: session_bytes,
            shared_bytes: 8,
            claimed_bytes: 0,
        },
        "the session is what the domain's models hold, and the state is a part of it"
    );
    assert_eq!(account(&of_unit), HeldAccount::default());
}

/// A load that fails leaves no session behind, so the next branch of the model loads it afresh and
/// fails on its own rather than waiting for a session that never comes.
#[nervix_primitives::test]
async fn a_failed_first_load_leaves_no_session_behind() {
    let executor = Executor::default();
    let prepared = table_scoring(&executor).await;
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("not_a_model.txt");
    let path = model("not_a_model.txt");
    let mut first = InferenceSession::new(None, state_metrics());
    let failed = first
        .load(&executor, &models, &model_identity, &path, &prepared)
        .await;
    assert!(failed.is_err(), "a file that is no model fails to load");
    assert_eq!(held(&executor, HeldMemoryHolder::Sessions), 0);
    let mut again = InferenceSession::new(None, state_metrics());
    let failed = again
        .load(&executor, &models, &model_identity, &path, &prepared)
        .await;
    assert!(
        failed.is_err(),
        "the next branch loads the file again and fails on its own"
    );
    assert_eq!(held(&executor, HeldMemoryHolder::Sessions), 0);
    assert!(first.needs_load() && again.needs_load());
}

#[nervix_primitives::test]
async fn a_refused_message_fails_alone_and_leaves_the_carried_state() {
    let executor = Executor::default();
    let (prepared, mut session) = checked_running(&executor).await;
    // A first feature of 2 asks the fixture to reshape its one-element score into two elements.
    let run = session
        .run(
            &executor,
            &prepared,
            &features(&[[1.0, 10.0], [2.0, 100.0], [1.0, 30.0]]),
        )
        .await;
    assert_eq!(run.accepted, vec![0, 2]);
    assert_eq!(run.refused.len(), 1);
    assert_eq!(run.refused[0].row, 1);
    assert!(matches!(
        run.refused[0].refusal,
        MessageRefusal::Model { .. }
    ));
    assert!(run.failed.is_empty());
    assert!(run.advanced);
    let outputs = run.outputs.expect("two accepted messages");
    assert_eq!(output_values(&outputs, 0, 0), vec![11.0]);
    assert_eq!(output_values(&outputs, 0, 1), vec![42.0]);
    assert_eq!(carried_values(&session), vec![2.0, 40.0]);
}

#[nervix_primitives::test]
async fn without_state_a_refused_message_fails_alone() {
    let executor = Executor::default();
    let prepared = prepared(
        &executor,
        vec![
            port("features", vec![fixed(2)]),
            port("state_in", vec![fixed(2)]),
        ],
        vec![
            output("score", vec![fixed(1)]),
            output("state_out", vec![fixed(2)]),
        ],
        InferencerExecutionMode::PerMessage,
        None,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("checked_running_sum.onnx");
    let mut session = InferenceSession::new(None, state_metrics());
    session
        .load(
            &executor,
            &models,
            &model_identity,
            &model("checked_running_sum.onnx"),
            &prepared,
        )
        .await
        .expect("the checked running sum loads with ordinary state ports");
    let rows = [[1.0, 10.0], [2.0, 100.0], [1.0, 30.0]]
        .iter()
        .map(|row| vec![("features", f32s(row)), ("state_in", f32s(&[0.0, 0.0]))])
        .collect();
    let run = session.run(&executor, &prepared, &mapped(rows)).await;
    assert_eq!(run.accepted, vec![0, 2]);
    assert_eq!(run.refused.len(), 1);
    assert_eq!(run.refused[0].row, 1);
    assert!(!run.advanced);
    let outputs = run.outputs.expect("two accepted messages");
    assert_eq!(output_values(&outputs, 0, 0), vec![11.0]);
    assert_eq!(output_values(&outputs, 0, 1), vec![31.0]);
}

#[nervix_primitives::test]
async fn a_batched_run_groups_messages_by_shape_and_keeps_their_arrival_order() {
    let executor = Executor::default();
    let sequence_axes = vec![
        InferencerTensorDimension::Batch,
        InferencerTensorDimension::Dynamic,
        fixed(2),
    ];
    let prepared = prepared(
        &executor,
        vec![
            port("features", sequence_axes.clone()),
            port("mask", sequence_axes.clone()),
        ],
        vec![output("scores", sequence_axes)],
        InferencerExecutionMode::Batched,
        None,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("dynamic_batch_score.onnx");
    let mut session = InferenceSession::new(None, state_metrics());
    session
        .load(
            &executor,
            &models,
            &model_identity,
            &model("dynamic_batch_score.onnx"),
            &prepared,
        )
        .await
        .expect("the dynamic batch model loads");
    let batch = mapped(vec![
        vec![
            ("features", sequence(&[[1.0, 10.0]])),
            ("mask", sequence(&[[100.0, 1000.0]])),
        ],
        vec![
            ("features", sequence(&[[2.0, 20.0], [4.0, 40.0]])),
            ("mask", sequence(&[[200.0, 2000.0], [400.0, 4000.0]])),
        ],
        vec![
            ("features", sequence(&[[3.0, 30.0]])),
            ("mask", sequence(&[[300.0, 3000.0]])),
        ],
    ]);
    let loaded = executor
        .snapshot()
        .semaphore(CpuSemaphore::DataPath)
        .completed;
    let run = session.run(&executor, &prepared, &batch).await;
    assert_eq!(run.accepted, vec![0, 1, 2]);
    let outputs = run.outputs.expect("three accepted messages");
    // The one-step sequences share one call, whose batch-wide mean feature is (2, 20).
    assert_eq!(output_values(&outputs, 0, 0), vec![103.0, 1030.0]);
    assert_eq!(
        output_values(&outputs, 0, 1),
        vec![204.0, 2040.0, 408.0, 4080.0]
    );
    assert_eq!(output_values(&outputs, 0, 2), vec![305.0, 3050.0]);
    assert_eq!(
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .completed
            - loaded,
        1
    );
}

#[nervix_primitives::test]
async fn a_batched_call_the_model_refuses_fails_its_messages_together() {
    let executor = Executor::default();
    let sequence_axes = vec![
        InferencerTensorDimension::Batch,
        InferencerTensorDimension::Dynamic,
        fixed(2),
    ];
    let prepared = prepared(
        &executor,
        vec![
            port("features", sequence_axes.clone()),
            port("mask", sequence_axes.clone()),
        ],
        vec![output("scores", sequence_axes)],
        InferencerExecutionMode::Batched,
        None,
    )
    .await;
    let models = LoadedModels::new(executor.held_memory());
    let model_identity = identity("dynamic_batch_score.onnx");
    let mut session = InferenceSession::new(None, state_metrics());
    session
        .load(
            &executor,
            &models,
            &model_identity,
            &model("dynamic_batch_score.onnx"),
            &prepared,
        )
        .await
        .expect("the dynamic batch model loads");
    // Two steps cannot be added to three, so the model refuses the second group's call.
    let batch = mapped(vec![
        vec![
            ("features", sequence(&[[1.0, 10.0]])),
            ("mask", sequence(&[[100.0, 1000.0]])),
        ],
        vec![
            ("features", sequence(&[[2.0, 20.0], [4.0, 40.0]])),
            ("mask", sequence(&[[1.0, 1.0], [2.0, 2.0], [3.0, 3.0]])),
        ],
    ]);
    let run = session.run(&executor, &prepared, &batch).await;
    assert_eq!(run.accepted, vec![0]);
    assert_eq!(run.failed.len(), 1);
    assert_eq!(run.failed[0].rows, vec![1]);
    assert!(matches!(
        run.failed[0].error.current_context(),
        InferencerError::Refused { .. }
    ));
    let outputs = run.outputs.expect("the first group's message");
    assert_eq!(output_values(&outputs, 0, 0), vec![102.0, 1020.0]);
}

#[test]
fn messages_join_and_split_around_a_non_leading_batch_axis() {
    let slices = [
        vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
        vec![10.0, 20.0, 30.0, 40.0, 50.0, 60.0],
    ];
    let borrowed = slices.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let mut joined = vec![0.0; 12];
    join_batch(&mut joined, &borrowed, &[2, 3], 1).expect("two messages of shape [2, 3]");
    assert_eq!(
        joined,
        vec![
            1.0, 2.0, 3.0, 10.0, 20.0, 30.0, 4.0, 5.0, 6.0, 40.0, 50.0, 60.0
        ]
    );
    let mut gathered = Vec::new();
    for (position, slice) in slices.iter().enumerate() {
        let shape = batch_slice(&joined, &[2, 2, 3], 1, position, &mut gathered);
        assert_eq!(shape, vec![2, 3]);
        assert_eq!(&gathered, slice);
    }
    let mut short = vec![0.0; 12];
    assert!(join_batch(&mut short, &[&slices[0], &[1.0]], &[2, 3], 1).is_err());
}

#[nervix_primitives::test]
async fn a_message_too_large_for_the_relay_limit_fails_alone_and_the_rest_are_chunked() {
    let executor = Executor::default();
    let prepared = prepared(
        &executor,
        vec![port("values", vec![InferencerTensorDimension::Dynamic])],
        vec![output("echo", vec![InferencerTensorDimension::Dynamic])],
        InferencerExecutionMode::PerMessage,
        None,
    )
    .await;
    let batch = mapped(vec![
        vec![(
            "values",
            RuntimeValue::Vec(vec![RuntimeValue::F32(OrderedFloat(1.0)); 2]),
        )],
        vec![(
            "values",
            RuntimeValue::Vec(vec![RuntimeValue::F32(OrderedFloat(1.0)); 64]),
        )],
        vec![(
            "values",
            RuntimeValue::Vec(vec![RuntimeValue::F32(OrderedFloat(1.0)); 2]),
        )],
        vec![(
            "values",
            RuntimeValue::Vec(vec![RuntimeValue::F32(OrderedFloat(1.0)); 2]),
        )],
    ]);
    // A message's own tensor sizes it, never a row slice whose list values the whole batch shares.
    let vector = &prepared.inputs[0].schema;
    let small = 2 * TensorColumn::message_bytes(vector, &[2], 2).expect("a pair's bytes");
    let large = 2 * TensorColumn::message_bytes(vector, &[64], 64).expect("64 values' bytes");
    // Two small messages fit one job; the large one fits none, and the whole batch fits no job.
    let limit = 2 * small;
    assert!(large > limit);
    assert!(2 * batch.estimated_bytes() > limit);
    let mut run = InferenceRun::default();
    let chunks = InferenceSession::plan_chunks(&prepared, &batch, limit, &mut run);
    assert_eq!(
        chunks
            .iter()
            .map(|chunk| chunk.rows.clone())
            .collect::<Vec<_>>(),
        vec![vec![0, 2], vec![3]]
    );
    assert_eq!(run.failed.len(), 1);
    assert_eq!(run.failed[0].rows, vec![1]);
    assert!(matches!(
        run.failed[0].error.current_context(),
        InferencerError::WorkingSet
    ));
}

#[nervix_primitives::test]
async fn a_batch_whose_working_set_fits_the_limit_runs_as_one_job() {
    let executor = Executor::default();
    let prepared = prepared(
        &executor,
        vec![port("values", vec![InferencerTensorDimension::Dynamic])],
        vec![output("echo", vec![InferencerTensorDimension::Dynamic])],
        InferencerExecutionMode::PerMessage,
        None,
    )
    .await;
    let pair = || {
        vec![(
            "values",
            RuntimeValue::Vec(vec![RuntimeValue::F32(OrderedFloat(1.0)); 2]),
        )]
    };
    let batch = mapped(vec![pair(), pair(), pair()]);
    let whole = 2 * batch.estimated_bytes();
    let mut run = InferenceRun::default();
    let chunks = InferenceSession::plan_chunks(&prepared, &batch, whole, &mut run);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].rows, vec![0, 1, 2]);
    assert_eq!(chunks[0].charge, whole);
    assert!(run.failed.is_empty());
}

/// An executor whose relay operation limit is `limit` bytes, so a batch whose messages together
/// exceed it runs as several admitted jobs.
fn executor_with_relay_limit(limit: u64) -> Executor {
    Executor::new(ExecutionConfig {
        limits: nervix_execution::OperationLimits {
            relay_decoded_bytes: ubyte::ByteUnit::Byte(limit),
            ..nervix_execution::OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .expect("a smaller relay operation limit keeps the default budgets valid")
}

/// One output batch that the checked running sum's declared `score` column cannot be joined with:
/// its column holds plain `F32` values instead of one-element tensors.
fn unjoinable_output() -> RecordBatch {
    let schema = StdArc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "score",
        arrow_schema::DataType::Float32,
        false,
    )]));
    let column: arrow_array::ArrayRef = StdArc::new(Float32Array::from(vec![0.0_f32]));
    RecordBatch::try_new(schema, vec![column]).expect("the column matches its own schema")
}

#[nervix_primitives::test]
async fn messages_that_fail_because_their_jobs_outputs_cannot_be_joined_leave_the_carried_state() {
    let executor = Executor::default();
    let (prepared, mut session) = checked_running(&executor).await;
    let first = session
        .run(&executor, &prepared, &features(&[[1.0, 10.0]]))
        .await;
    assert!(first.advanced);
    assert_eq!(carried_values(&session), vec![1.0, 10.0]);

    // The relay operation limit holds one message's working set and not two, so each message of
    // the batch runs as its own admitted job. A first feature of 1 keeps the fixture's one-element
    // score.
    let batch = features(&[[1.0, 20.0], [1.0, 30.0], [1.0, 40.0]]);
    let row_bytes = prepared
        .message_bytes(&batch, 0)
        .expect("the message's tensors are readable");
    let one_message = prepared
        .message_working_bytes(row_bytes)
        .expect("one message's working set fits in u64");
    let mut planned = InferenceRun::default();
    let chunks = InferenceSession::plan_chunks(&prepared, &batch, one_message, &mut planned);
    assert_eq!(chunks.len(), 3);
    let narrow = executor_with_relay_limit(one_message);
    let mut jobs = session.run_jobs(&narrow, &prepared, &batch).await;
    assert_eq!(
        jobs.run.accepted,
        vec![0, 1, 2],
        "refused {:?}, failed {:?}",
        jobs.run.refused,
        jobs.run.failed
    );
    assert_eq!(jobs.outputs.len(), 3);

    // Joining several jobs' outputs fails only when the joined columns would overflow their
    // offsets, which takes more tensor values than a test can allocate. An output the declared
    // schema cannot join with makes the same join fail.
    jobs.outputs.push(unjoinable_output());
    let run = session.join_outputs(&prepared, jobs);
    assert!(run.outputs.is_none());
    assert!(run.accepted.is_empty());
    assert_eq!(run.failed.len(), 1);
    assert_eq!(run.failed[0].rows, vec![0, 1, 2]);
    assert!(matches!(
        run.failed[0].error.current_context(),
        InferencerError::OutputBatch
    ));
    // Admission publishes a generation only for a run that advanced the carried state.
    assert!(!run.advanced);
    assert_eq!(carried_values(&session), vec![1.0, 10.0]);

    // The failed messages come again, and each counts once.
    let again = session.run(&narrow, &prepared, &batch).await;
    assert!(again.advanced);
    assert_eq!(again.accepted, vec![0, 1, 2]);
    let outputs = again.outputs.expect("three accepted messages");
    assert_eq!(output_values(&outputs, 0, 0), vec![32.0]);
    assert_eq!(output_values(&outputs, 0, 1), vec![63.0]);
    assert_eq!(output_values(&outputs, 0, 2), vec![104.0]);
    assert_eq!(carried_values(&session), vec![4.0, 100.0]);
}

#[nervix_primitives::test]
async fn abandoning_a_wait_for_a_held_permit_keeps_the_branch_session_and_its_state() {
    let mut config = ExecutionConfig::default();
    config.permits.data_path = NonZeroUsize::MIN;
    let executor = Executor::new(config).expect("one data-path permit");
    let (prepared, mut session) = checked_running(&executor).await;
    let first = session
        .run(&executor, &prepared, &features(&[[1.0, 10.0]]))
        .await;
    assert_eq!(first.accepted, vec![0]);
    let (started, has_started) = nervix_primitives::sync::oneshot::channel();
    let (release, released) = nervix_primitives::sync::oneshot::channel();
    let occupied = executor.clone();
    let occupying_charge = executor
        .try_reserve(nervix_execution::DataKind::Completion, 1)
        .expect("the occupying job has a charge");
    let occupying = nervix_primitives::task::spawn(async move {
        occupied
            .run_behind(
                CpuSemaphore::DataPath,
                occupying_charge,
                move |_charge, _| {
                    started.send(()).expect("the test waits for occupation");
                    released
                        .blocking_recv()
                        .expect("the test releases its permit");
                },
            )
            .await
    });
    has_started
        .await
        .expect("the sole data-path permit is held");
    let queued_executor = executor.clone();
    let queued_charge = executor
        .try_reserve(nervix_execution::DataKind::Completion, 1)
        .expect("the queued job has a charge");
    let queued = nervix_primitives::task::spawn(async move {
        queued_executor
            .run_behind(CpuSemaphore::DataPath, queued_charge, |_charge, _| ())
            .await
    });
    while executor
        .snapshot()
        .semaphore(CpuSemaphore::DataPath)
        .waiting
        != 1
    {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::task::yield_now().await;
    }
    let before = session
        .carried()
        .verified("the session carries STATE")
        .generation();
    let batch = features(&[[1.0, 1000.0]]);
    let mut waiting = Box::pin(session.run(&executor, &prepared, &batch));
    let pending = futures_util::poll!(waiting.as_mut()).is_pending();
    // Abandon the wait for the held permit without moving the branch's native session into a job.
    drop(waiting);
    release
        .send(())
        .expect("the occupying job retains its release receiver");
    occupying
        .await
        .expect("the occupying task joins")
        .expect("the occupying job exits");
    queued
        .await
        .expect("the queued task joins")
        .expect("the queued job exits");
    assert!(pending, "an accepted inference waits for the held permit");
    assert!(
        !session.needs_load(),
        "abandoning the wait retains the branch's native session"
    );
    assert!(Arc::ptr_eq(
        &before,
        &session
            .carried()
            .verified("the session carries STATE")
            .generation()
    ));
    let next = session
        .run(&executor, &prepared, &features(&[[1.0, 30.0]]))
        .await;
    let outputs = next
        .outputs
        .expect("the next message runs on the retained session");
    assert_eq!(output_values(&outputs, 0, 0), vec![42.0]);
    assert_eq!(carried_values(&session), vec![2.0, 40.0]);
}

#[nervix_primitives::test]
async fn a_native_refusal_reaches_the_log_without_tensor_values() {
    let executor = Executor::default();
    let (prepared, mut session) = checked_running(&executor).await;
    let logs = crate::captured_logs::CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .with_max_level(tracing::Level::ERROR)
        .finish();
    let dispatch = tracing::Dispatch::new(subscriber);
    let definition = prepared.clone();
    let generation = session
        .carried()
        .verified("the session carries STATE")
        .generation();
    let bound = session
        .bound
        .take()
        .verified("the checked running sum loaded its session");
    drop(session);
    let batch = features(&[[314159.0, 10.0]]);
    let limit = executor.limits().relay_decoded_bytes.as_u64();
    let charge = executor
        .try_reserve(nervix_execution::DataKind::Completion, 4096)
        .expect("the tiny diagnostic invocation has bounded working memory");
    let outcome = executor
        .run_behind(
            CpuSemaphore::DataPath,
            charge,
            move |_charge, cancellation| {
                tracing::dispatcher::with_default(&dispatch, || {
                    bound.run_messages(
                        &definition,
                        Some(&*generation),
                        &batch,
                        &[0],
                        limit,
                        cancellation,
                    )
                })
            },
        )
        .await
        .expect("the diagnostic invocation is admitted");
    assert_eq!(
        outcome.refused.len(),
        1,
        "the requested shape refuses this row"
    );
    let diagnostics = logs.contents();
    assert!(
        !diagnostics.is_empty(),
        "the native refusal must retain its diagnostic"
    );
    assert!(
        diagnostics.lines().all(|line| {
            line.contains("native ONNX diagnostic")
                && line.contains("native_level=Error")
                && line.contains("native_site=")
        }),
        "native diagnostics must project a static message, severity and code site: {diagnostics}"
    );
    assert!(
        !diagnostics.contains("314159"),
        "a native diagnostic must not expose the data-derived dimension"
    );
}
