//! Direct evidence for the carried state of an inferencer branch.
//!
//! Layer: test harness.
//! Owns: forced and frozen publication of carried generations, and the native snapshot projection.
//! Depends on: the production carried-state owner and its publication.
//! Must not know: graph scheduling or registry implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks carried native tensors and their publication"
    )
)]

use std::{num::NonZeroU32, time::Duration};

use meticulous::ResultExt as _;
use nervix_models::{
    InferencerTensorElementType, InferencerTensorRepresentation, InferencerTensorSchema,
};
use nervix_primitives::time::{sleep, timeout};

use super::*;
use crate::{
    registry::InferencerStatePortPlan,
    runtime::{
        PersistedRuntimeStateEntry, Runtime, RuntimeState, RuntimeStatePlacement,
        ScheduledStateAssignment, ScheduledStateIdentity,
        published_generation::PublishedGenerations, state_replication::routing::ReplicatedState,
        test_fixtures::string_branch_key,
    },
};

/// The metrics a carried state of these tests tracks its bytes in.
fn state_metrics() -> crate::metrics::InferencerStateMetrics {
    let metrics = crate::metrics::RuntimeMetrics::default();
    let domain = "inference_tests"
        .parse()
        .assured("the test domain is valid");
    let name = "scoring".parse().assured("the test inferencer is valid");
    metrics.inferencer_state_metrics(&domain, &name, nervix_models::Unit::SINGLE, None)
}

#[cfg(feature = "shuttle")]
fn empty_initial() -> Arc<PreparedInitial> {
    let held = nervix_execution::Executor::default()
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::State);
    Arc::new(PreparedInitial::new(Vec::new(), &held, 0))
}

fn schema(dimensions: &[u32]) -> InferencerTensorSchema {
    InferencerTensorSchema {
        representation: InferencerTensorRepresentation::Dense,
        element_type: InferencerTensorElementType::F32,
        dimensions: dimensions
            .iter()
            .map(|size| {
                InferencerTensorDimension::Fixed(
                    NonZeroU32::new(*size).expect("test axes are positive"),
                )
            })
            .collect(),
    }
}

/// The fixture's successive cumulative tensors each stand for one acknowledged row. Native
/// values are prepared outside the model; publication/cut ordering uses selected primitives.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_forced_inferencer_publication_holds_every_row_acknowledged_before_the_cut() {
    use meticulous::OptionExt as _;
    use nervix_primitives::sync::{mpsc, oneshot, watch};

    use crate::runtime::{CapturedInferencer, inferencer_state::ReplicatedInferencerState};

    let tensors = [vec![1.0, 10.0], vec![3.0, 30.0]].map(|values| {
        Arc::new(NativeGeneration::from_successors(vec![
            Tensor::<f32>::from_array(([2], values))
                .assured("the fixed F32 fixture builds")
                .into_dyn(),
        ]))
    });
    nervix_model_harness::shuttle::check_interleavings(move || {
        let tensors = tensors.clone();
        shuttle::future::block_on(async move {
            let placement = RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: nervix_models::DomainName::parse("inference").assured("a valid domain"),
                state: RuntimeState::Inferencer {
                    schema: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                    model: nervix_models::InferencerModelFingerprint::from_digest([9; 32]),
                },
                kind: nervix_models::ModelKind::Inferencer,
                identifier: nervix_models::ModelName::parse("running")
                    .assured("a valid model name"),
                unit: nervix_models::Unit::SINGLE,
                branch_key: None,
            };
            let state = Arc::new(ReplicatedInferencerState::from_generations(
                placement,
                PublishedGenerations::restored(0, None),
            ));
            let (updates, mut rows) =
                mpsc::channel::<(Arc<NativeGeneration>, oneshot::Sender<()>)>(1);
            let (requests, mut cuts) = mpsc::channel::<oneshot::Sender<()>>(1);
            let (acknowledged, mut acknowledgements) = watch::channel(0u64);
            let branch_state = state.clone();
            let metrics = state_metrics();
            let branch = nervix_primitives::task::spawn(async move {
                let mut carried = None::<CarriedState>;
                let (mut rows_open, mut cuts_open) = (true, true);
                while rows_open || cuts_open {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::select! {
                        biased;
                        cut = cuts.recv(), if cuts_open => match cut {
                            Some(answer) => {
                                if let Some(carried) = &carried { carried.publish(); }
                                answer.send(()).assured("the cut waits for forced publication");
                            }
                            None => cuts_open = false,
                        },
                        row = rows.recv(), if rows_open => match row {
                            Some((generation, answer)) => {
                                let current = CarriedState {
                                    generation,
                                    initial: empty_initial(),
                                    has_record: true,
                                    publication: branch_state.clone(),
                                    incarnation: 17,
                                    snapshot_bytes: 1024,
                                    bytes: metrics.track_branch(8),
                                };
                                current.publish();
                                carried = Some(current);
                                answer.send(()).assured("the source waits for its admitted row");
                            }
                            None => rows_open = false,
                        },
                    }
                }
            });
            let source = nervix_primitives::task::spawn(async move {
                for (index, generation) in tensors.into_iter().enumerate() {
                    let (answer, applied) = oneshot::channel();
                    updates
                        .send((generation, answer))
                        .await
                        .assured("the branch receives both rows");
                    applied.await.assured("the branch acknowledges publication");
                    acknowledged.send_replace(u64::try_from(index + 1).assured("two rows fit"));
                }
            });
            let before = *acknowledgements
                .wait_for(|count| *count >= 1)
                .await
                .assured("the cut bounds a real acknowledged row");
            let (answer, published) = oneshot::channel();
            requests
                .send(answer)
                .await
                .assured("the branch accepts the checkpoint");
            published.await.assured("the cut awaits forced publication");
            let captured = CapturedInferencer::published(&state)
                .assured("the cut retains a concrete inference generation");
            let revision = captured.revision();
            let retained = captured
                .published_generation()
                .assured("the cut retained a native publication");
            assert_eq!(retained.incarnation, 17);
            let (_, values) = retained
                .generation
                .input(0)
                .try_extract_tensor::<f32>()
                .assured("the captured tensor is F32");
            let expected = if before == 1 {
                [1.0, 10.0]
            } else {
                [3.0, 30.0]
            };
            assert!(
                values[0] >= expected[0] && values[1] >= expected[1],
                "the tensors contain every row acknowledged before the cut"
            );
            let bits = values
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>();
            assert!(
                revision >= before,
                "the frozen generation includes every acknowledged row"
            );
            drop(requests);
            source
                .await
                .assured("Shuttle fails the execution if its task panics");
            branch
                .await
                .assured("Shuttle fails the execution if its task panics");
            let retained = captured
                .published_generation()
                .assured("the frozen publication remains present");
            let (_, values) = retained
                .generation
                .input(0)
                .try_extract_tensor::<f32>()
                .assured("the retained tensor stays F32");
            assert_eq!(
                values
                    .iter()
                    .map(|value| value.to_bits())
                    .collect::<Vec<_>>(),
                bits,
                "later publications cannot alter the cut's tensor bits"
            );
            assert_eq!(
                captured.revision(),
                revision,
                "later publications cannot replace the cut"
            );
        });
    });
}
#[test]
fn bolero_native_snapshot_projection_preserves_tensor_shapes_and_float_bits() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(512)
        .for_each(|bytes| {
            let mut values = vec![
                0.0,
                -0.0,
                f32::from_bits(0x7fc1_2345),
                f32::from_bits(0x7f80_0001),
                f32::INFINITY,
                f32::NEG_INFINITY,
            ];
            values.extend(bytes.chunks(4).map(|chunk| {
                let mut word = [0; 4];
                word[..chunk.len()].copy_from_slice(chunk);
                f32::from_bits(u32::from_le_bytes(word))
            }));
            let expected = values
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>();
            let tensor_schema =
                schema(&[u32::try_from(values.len()).expect("the bounded shape fits")]);
            let plan = InferencerStatePlan {
                bytes_per_branch: u64::try_from(values.len() * size_of::<f32>())
                    .expect("the bounded tensor fits"),
                bindings: vec![InferencerStatePortPlan {
                    field: nervix_models::FieldName::parse("total").expect("a fixture field"),
                    sensitive: false,
                    input: "state_in".into(),
                    output: "state_out".into(),
                    schema: tensor_schema,
                    elements: values.len(),
                    initial: InferencerStateInitial::Zeros,
                }],
            };
            crate::runtime::native_checkpoint_properties::in_admitted_job(move |cancellation| {
                let tensor = crate::inferencer_state_snapshot::TensorSnapshot {
                    shape: vec![u64::try_from(values.len()).expect("the bounded length fits u64")],
                    values: std::borrow::Cow::Owned(values),
                };
                let generation = NativeGeneration::restore(vec![tensor], &plan, cancellation)
                    .expect("the current native tensor restores");
                let projected = generation
                    .snapshot(cancellation)
                    .expect("the current native tensor projects");
                assert_eq!(projected.len(), 1);
                assert_eq!(
                    projected[0].shape,
                    [u64::try_from(expected.len()).expect("the bounded length fits u64")]
                );
                assert_eq!(
                    projected[0]
                        .values
                        .iter()
                        .map(|value| value.to_bits())
                        .collect::<Vec<_>>(),
                    expected
                );
            });
        });
}

/// Native fixtures are opaque immutable values. Shuttle explores only the production carrier's
/// publication/capture and the branch's freeze boundary, not ONNX or reference-count ordering.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_inferencer_publication_keeps_captured_tensors_stable_through_handoff_freeze() {
    use nervix_models::{InferencerModelFingerprint, SchemaFingerprint};
    use nervix_primitives::sync::{mpsc, oneshot, watch};

    use crate::runtime::{
        RuntimeState, RuntimeStatePlacement, inferencer_state::ReplicatedInferencerState,
        published_generation::PublishedGenerations,
    };
    let first = Arc::new(NativeGeneration::from_successors(vec![
        Tensor::<f32>::from_array(([2], vec![1.0, 10.0]))
            .expect("the bounded native fixture builds")
            .into_dyn(),
    ]));
    let second = Arc::new(NativeGeneration::from_successors(vec![
        Tensor::<f32>::from_array(([2], vec![3.0, 30.0]))
            .expect("the bounded native fixture builds")
            .into_dyn(),
    ]));
    nervix_model_harness::shuttle::check_interleavings(move || {
        let first = first.clone();
        let second = second.clone();
        shuttle::future::block_on(async move {
            let placement = RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: nervix_models::DomainName::parse("inference").expect("valid domain"),
                state: RuntimeState::Inferencer {
                    schema: SchemaFingerprint::from_digest([7; 32]),
                    model: InferencerModelFingerprint::from_digest([9; 32]),
                },
                kind: nervix_models::ModelKind::Inferencer,
                identifier: nervix_models::ModelName::parse("running").expect("valid node"),
                unit: nervix_models::Unit::SINGLE,
                branch_key: None,
            };
            let state = Arc::new(ReplicatedInferencerState::from_generations(
                placement,
                PublishedGenerations::restored(0, None),
            ));
            let (admitted, mut admissions) = mpsc::channel::<Arc<NativeGeneration>>(1);
            let (frozen, mut freezes) = mpsc::channel::<oneshot::Sender<()>>(1);
            let (acknowledged, mut acknowledgements) = watch::channel(0_u64);
            let branch_state = state.clone();
            let metrics = state_metrics();
            let branch = nervix_primitives::task::spawn(async move {
                let mut revision = 0;
                loop {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::select! {
                        biased;
                        request = freezes.recv() => {
                            let answer = request.expect("the freeze caller remains alive");
                            answer.send(()).expect("the capture waits for freeze");
                            break;
                        }
                        generation = admissions.recv() => {
                            let Some(generation) = generation else { continue; };
                            let carried = CarriedState {
                                generation,
                                initial: empty_initial(),
                                has_record: true,
                                publication: branch_state.clone(),
                                incarnation: 17,
                                snapshot_bytes: crate::inferencer_state_snapshot::footprint([(1, 2)]).expect("bounded footprint"),
                                bytes: metrics.track_branch(8),
                            };
                            carried.publish();
                            revision += 1;
                            acknowledged.send_replace(revision);
                        }
                    }
                }
            });
            admitted
                .send(first)
                .await
                .expect("the first batch is admitted");
            acknowledgements
                .wait_for(|revision| *revision >= 1)
                .await
                .expect("the branch acknowledges publication");
            let writer = state.generations.load();
            let writer_value = writer
                .value
                .as_ref()
                .expect("the first batch published")
                .generation
                .clone();
            let before = writer_value
                .input(0)
                .try_extract_tensor::<f32>()
                .expect("F32 fixture")
                .1
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>();
            let next = nervix_primitives::task::spawn(async move {
                let _ = admitted.send(second).await;
            });
            let (answer, answered) = oneshot::channel();
            frozen
                .send(answer)
                .await
                .expect("the branch receives its freeze");
            answered.await.expect("the branch finishes its freeze");
            let captured = state.generations.load();
            assert!(captured.revision >= writer.revision);
            assert_eq!(
                captured
                    .value
                    .as_ref()
                    .expect("the frozen state retains its last publication")
                    .incarnation,
                17
            );
            assert_eq!(
                before,
                writer_value
                    .input(0)
                    .try_extract_tensor::<f32>()
                    .expect("F32 fixture")
                    .1
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>()
            );
            next.await.expect("the modeled submission finishes");
            branch.await.expect("the modeled branch finishes");
        });
    });
}

/// The lifetime whose tensors `saved` restores, or nothing when the copy says that none is left.
async fn restored_lifetime(
    saved: PersistedRuntimeStateEntry,
    placement: &RuntimeStatePlacement,
    plan: &InferencerStatePlan,
    executor: &Executor,
) -> Option<u64> {
    let reservation = executor
        .reserve(nervix_execution::DataKind::Source, 64 * 1024)
        .await
        .expect("a copy of two values fits its grant");
    let restored = ReplicatedInferencerState::new(
        placement.clone(),
        Some((saved, reservation)),
        plan,
        executor,
    )
    .await
    .expect("the saved copy restores");
    let published = restored.generations.load();
    published.value.as_ref().map(|carried| carried.incarnation)
}

/// A key's claimant had acme's branch released, and the branch's partition then removed it. The
/// branch's task ended at its release, so its former unit empties the tensors it kept for the
/// claimant: they leave the node's replication route and its state store, and beta keeps its own.
#[nervix_primitives::test]
async fn a_released_branch_its_partition_removes_leaves_no_tensors() {
    const LIFETIME: u64 = 3;
    let directory = tempfile::tempdir().expect("the state directory opens");
    let database = fjall::Database::builder(directory.path())
        .open()
        .expect("a new state directory opens");
    let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
        .expect("a runtime opens an empty state store");
    let store = runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store");
    let plan = InferencerStatePlan {
        bytes_per_branch: 8,
        bindings: vec![InferencerStatePortPlan {
            field: nervix_models::FieldName::parse("total").expect("a fixture field"),
            sensitive: false,
            input: "state_in".into(),
            output: "state_out".into(),
            schema: schema(&[2]),
            elements: 2,
            initial: InferencerStateInitial::Zeros,
        }],
    };
    let domain = nervix_models::DomainName::parse("inference").expect("a valid domain");
    let processor = nervix_models::ModelName::parse("running").expect("a valid model name");
    let unit = nervix_models::Unit::partition(3);
    let schema = nervix_models::SchemaFingerprint::from_digest([7; 32]);
    let model = nervix_models::InferencerModelFingerprint::from_digest([9; 32]);
    // A route is installed only for a unit whose state assignment this node holds.
    runtime.publish_unit_state_assignment(
        nervix_models::DomainNodeUnitRef::new(
            nervix_models::DomainNodeRef::node_in(
                domain.clone(),
                nervix_models::ModelKind::Inferencer,
                processor.clone(),
            ),
            unit,
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                schema_fingerprint: schema,
                inferencer_model: Some(model),
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );
    let placed = |key: &str| RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain.clone(),
        state: RuntimeState::Inferencer { schema, model },
        kind: nervix_models::ModelKind::Inferencer,
        identifier: processor.clone(),
        unit,
        branch_key: string_branch_key("tenant", key),
    };
    let released = placed("acme");
    let living = placed("beta");
    for placement in [&released, &living] {
        let tensors = NativeGeneration::from_successors(vec![
            Tensor::<f32>::from_array(([2], vec![1.0, 10.0]))
                .expect("the bounded native tensor builds")
                .into_dyn(),
        ]);
        let state = Arc::new(ReplicatedInferencerState::from_generations(
            placement.clone(),
            PublishedGenerations::restored(0, None),
        ));
        state.publish(Some(InferencerGeneration::new(
            LIFETIME,
            Arc::new(tensors),
            plan.snapshot_bytes()
                .expect("the bounded plan has a snapshot size"),
        )));
        state
            .persist_published(&store, runtime.executor(), &runtime.inner.snapshot_staging)
            .await
            .expect("a branch saves its tensors");
        runtime.publish_state_replication_route(placement, ReplicatedState::Inferencer(state));
    }
    let saved = |placement: &RuntimeStatePlacement| {
        store
            .latest_snapshot(placement)
            .expect("the store reads its own copy")
            .expect("every branch of the test saved a copy")
    };
    let kept = saved(&released);
    let kept_revision = kept.lsm;
    assert_eq!(
        restored_lifetime(kept, &released, &plan, runtime.executor()).await,
        Some(LIFETIME)
    );

    let routing = &runtime.inner.state_replication_routing;
    assert!(
        routing.inferencer(&released).is_some() && routing.inferencer(&living).is_some(),
        "both branches' tensors are routed before the removal"
    );

    runtime.withdraw_released_branch_state(&released);

    assert!(
        routing.inferencer(&released).is_none(),
        "the node still answers for a removed branch's tensors"
    );
    assert!(routing.inferencer(&living).is_some());
    let left = timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let left = saved(&released);
            if left.lsm > kept_revision {
                return left;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the empty copy follows the removal");
    assert_eq!(
        restored_lifetime(left, &released, &plan, runtime.executor()).await,
        None,
        "the state store keeps a removed branch's tensors"
    );
    assert_eq!(
        restored_lifetime(saved(&living), &living, &plan, runtime.executor()).await,
        Some(LIFETIME),
        "a branch that lives on keeps its tensors"
    );
}

/// The plan of one carried field `total` of two values, which starts at zeros.
fn running_total_plan() -> InferencerStatePlan {
    InferencerStatePlan {
        bytes_per_branch: 8,
        bindings: vec![InferencerStatePortPlan {
            field: nervix_models::FieldName::parse("total").expect("a fixture field"),
            sensitive: false,
            input: "state_in".into(),
            output: "state_out".into(),
            schema: schema(&[2]),
            elements: 2,
            initial: InferencerStateInitial::Zeros,
        }],
    }
}

/// `plan` prepared as an inferencer prepares its `STATE`, with its zeros held on `line`.
fn prepared_state(plan: InferencerStatePlan, line: &HeldLine) -> PreparedState {
    let zeros = Tensor::<f32>::from_array(([2], vec![0.0, 0.0]))
        .expect("the bounded native tensor builds")
        .into_dyn();
    PreparedState {
        initial: Arc::new(PreparedInitial::new(
            vec![zeros],
            line,
            plan.bytes_per_branch,
        )),
        plan,
    }
}

/// Where the branch of `key` keeps the tensors of the test inferencer.
fn carried_placement(key: &str) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: nervix_models::DomainName::parse("inference").expect("a valid domain"),
        state: RuntimeState::Inferencer {
            schema: nervix_models::SchemaFingerprint::from_digest([7; 32]),
            model: nervix_models::InferencerModelFingerprint::from_digest([9; 32]),
        },
        kind: nervix_models::ModelKind::Inferencer,
        identifier: nervix_models::ModelName::parse("running").expect("a valid model name"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", key),
    }
}

/// The tensors a branch of the lifetime `incarnation` carries, every value `value`.
fn carried_by(incarnation: u64, value: f32, plan: &InferencerStatePlan) -> InferencerGeneration {
    let tensor = Tensor::<f32>::from_array(([2], vec![value; 2]))
        .expect("the bounded native tensor builds")
        .into_dyn();
    InferencerGeneration::new(
        incarnation,
        Arc::new(NativeGeneration::from_successors(vec![tensor])),
        plan.snapshot_bytes()
            .expect("the bounded plan has a snapshot size"),
    )
}

/// The lifetime and the values of the tensors `publication` holds, or nothing when it holds none.
fn published_tensors(publication: &ReplicatedInferencerState) -> Option<(u64, Vec<f32>)> {
    let published = publication.generations.load();
    let carried = published.value.as_ref()?;
    let (_, values) = carried
        .generation
        .tensor(0)
        .expect("a carried generation holds its one tensor");
    Some((carried.incarnation, values.to_vec()))
}

/// A crash can leave a unit's branch list older than the tensors acme's present lifetime saved, so
/// the unit restores the lifetime that the present one replaced. Opening that former lifetime, a
/// checkpoint of it and its removal all leave the present lifetime's tensors as they are, and
/// acme's present branch continues from them.
#[test]
fn a_stale_lifetime_leaves_the_present_lifetimes_tensors_alone() {
    const REPLACED: u64 = 4;
    const PRESENT: u64 = 5;
    let executor = Executor::default();
    let line = executor
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::State);
    let plan = running_total_plan();
    let snapshot_bytes = plan
        .snapshot_bytes()
        .expect("the bounded plan has a snapshot size");
    let prepared = prepared_state(plan, &line);
    let publication = Arc::new(ReplicatedInferencerState::from_generations(
        carried_placement("acme"),
        PublishedGenerations::restored(0, None),
    ));
    publication.publish(Some(carried_by(PRESENT, 7.0, &prepared.plan)));
    let saved = publication.generations.load().revision;

    let stale = CarriedState::restore(
        publication.clone(),
        &prepared,
        REPLACED,
        snapshot_bytes,
        state_metrics(),
    );
    stale.checkpoint();
    stale.evict();

    assert_eq!(
        publication.generations.load().revision,
        saved,
        "the former lifetime published over the present lifetime's tensors"
    );
    assert_eq!(
        published_tensors(&publication),
        Some((PRESENT, vec![7.0, 7.0]))
    );
    let present = CarriedState::restore(
        publication,
        &prepared,
        PRESENT,
        snapshot_bytes,
        state_metrics(),
    );
    let generation = present.generation();
    let (_, values) = generation
        .tensor(0)
        .expect("a carried generation holds its one tensor");
    assert_eq!(
        values,
        &[7.0, 7.0],
        "acme's present branch started over instead of continuing"
    );
}

/// A branch never reads the tensors an earlier lifetime of its key left: it withdraws them as it
/// opens its state. And a branch the partition removes takes its own tensors with it.
#[test]
fn an_earlier_lifetimes_tensors_are_withdrawn_and_a_removed_branch_takes_its_own() {
    const EARLIER: u64 = 3;
    const LIFETIME: u64 = 5;
    let executor = Executor::default();
    let line = executor
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::State);
    let plan = running_total_plan();
    let snapshot_bytes = plan
        .snapshot_bytes()
        .expect("the bounded plan has a snapshot size");
    let prepared = prepared_state(plan, &line);
    let publication = Arc::new(ReplicatedInferencerState::from_generations(
        carried_placement("acme"),
        PublishedGenerations::restored(0, None),
    ));
    publication.publish(Some(carried_by(EARLIER, 3.0, &prepared.plan)));

    let branch = CarriedState::restore(
        publication.clone(),
        &prepared,
        LIFETIME,
        snapshot_bytes,
        state_metrics(),
    );
    assert_eq!(
        published_tensors(&publication),
        None,
        "the earlier lifetime's tensors are still published"
    );
    branch.publish();
    assert_eq!(
        published_tensors(&publication),
        Some((LIFETIME, vec![0.0, 0.0]))
    );
    branch.evict();
    assert_eq!(
        published_tensors(&publication),
        None,
        "a removed branch's tensors outlive it"
    );
}

/// A partition that lost its list of branches numbers them anew, so a branch built for a key
/// withdraws the tensors any other lifetime of the key published, a later number included. It
/// keeps what its own lifetime published, as acme's present branch does when a unit restored from
/// a stale list builds it again.
#[test]
fn a_branch_built_for_a_key_withdraws_every_other_lifetimes_tensors_and_keeps_its_own() {
    const RENUMBERED: u64 = 4;
    const ENDED: u64 = 7;
    const PRESENT: u64 = 5;
    let executor = Executor::default();
    let line = executor
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::State);
    let plan = running_total_plan();
    let snapshot_bytes = plan
        .snapshot_bytes()
        .expect("the bounded plan has a snapshot size");
    let prepared = prepared_state(plan, &line);
    let publication = Arc::new(ReplicatedInferencerState::from_generations(
        carried_placement("acme"),
        PublishedGenerations::restored(0, None),
    ));
    publication.publish(Some(carried_by(ENDED, 7.0, &prepared.plan)));

    let created = CarriedState::restore(
        publication.clone(),
        &prepared,
        RENUMBERED,
        snapshot_bytes,
        state_metrics(),
    );
    assert_eq!(
        published_tensors(&publication),
        Some((ENDED, vec![7.0, 7.0]))
    );
    created.begin();
    assert_eq!(
        published_tensors(&publication),
        None,
        "a created branch left the tensors of a lifetime that has ended"
    );

    publication.publish(Some(carried_by(PRESENT, 5.0, &prepared.plan)));
    let present = CarriedState::restore(
        publication.clone(),
        &prepared,
        PRESENT,
        snapshot_bytes,
        state_metrics(),
    );
    present.begin();
    assert_eq!(
        published_tensors(&publication),
        Some((PRESENT, vec![5.0, 5.0])),
        "a branch built again withdrew the tensors its own lifetime saved"
    );
}

#[test]
fn carried_tensor_bytes_follow_distinct_branch_publications_and_their_readers() {
    let executor = Executor::default();
    let memory = executor.held_memory();
    let line = memory.line(nervix_models::HeldMemoryHolder::State);
    let generation = |value| {
        let tensor = Tensor::<f32>::from_array(([2], vec![value; 2]))
            .expect("the bounded native tensor builds")
            .into_dyn();
        Arc::new(NativeGeneration::from_successors(vec![tensor]).account(&line, 8))
    };
    let first_a = generation(1.0);
    assert_eq!(memory.report().total_bytes, 8);
    let branch_b = generation(2.0);
    assert_eq!(memory.report().total_bytes, 16);
    let snapshot_a = first_a.clone();
    let branch_a = generation(3.0);
    drop(first_a);
    assert_eq!(memory.report().total_bytes, 24);
    drop(snapshot_a);
    assert_eq!(memory.report().total_bytes, 16);
    drop(branch_b);
    assert_eq!(memory.report().total_bytes, 8);
    drop(branch_a);
    assert_eq!(memory.report().total_bytes, 0);
}

#[test]
fn initial_tensor_bytes_follow_branches_and_readers_sharing_the_definition() {
    let memory = nervix_execution::HeldMemory::new();
    let line = memory.line(nervix_models::HeldMemoryHolder::State);
    let tensor = Tensor::<f32>::from_array(([2], vec![1.0, 10.0]))
        .expect("the bounded native tensor builds")
        .into_dyn();
    let definition = Arc::new(PreparedInitial::new(vec![tensor], &line, 8));
    assert_eq!(memory.report().total_bytes, 0);

    let branch_a = Arc::new(NativeGeneration::carry_initial(&definition));
    let branch_b = NativeGeneration::carry_initial(&definition);
    let captured = branch_a.clone();
    assert_eq!(branch_a.held_bytes(), 8);
    assert_eq!(branch_b.held_bytes(), 8);
    assert_eq!(memory.report().total_bytes, 8);
    drop(branch_a);
    drop(branch_b);
    assert_eq!(memory.report().total_bytes, 8);
    let (_, values) = captured
        .tensor(0)
        .expect("the capture still retains its tensor");
    assert_eq!(values, &[1.0, 10.0]);
    drop(captured);
    assert_eq!(memory.report().total_bytes, 0);

    let next = NativeGeneration::carry_initial(&definition);
    assert_eq!(memory.report().total_bytes, 8);
    drop(next);
    assert_eq!(memory.report().total_bytes, 0);
}

#[test]
fn clear_and_replace_update_carried_state_publish_and_preserve_exact_float_bits() {
    use meticulous::OptionExt as _;

    const LIFETIME: u64 = 11;
    let executor = Executor::default();
    let line = executor
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::State);
    let plan = running_total_plan();
    let snapshot_bytes = plan
        .snapshot_bytes()
        .assured("the bounded plan has a snapshot size");
    let prepared = prepared_state(plan, &line);
    let publication = Arc::new(ReplicatedInferencerState::from_generations(
        carried_placement("acme"),
        PublishedGenerations::restored(0, None),
    ));

    let mut branch = CarriedState::restore(
        publication.clone(),
        &prepared,
        LIFETIME,
        snapshot_bytes,
        state_metrics(),
    );
    assert!(
        branch.carried_record().is_none(),
        "a fresh branch without a snapshot has no carried record yet"
    );
    assert_eq!(branch.clear(None), 0);

    // Install a first model-call generation and publish it.
    let first_tensor = Tensor::<f32>::from_array(([2], vec![3.5, 4.5]))
        .assured("fixed F32 tensor")
        .into_dyn();
    let first = Arc::new(NativeGeneration::from_successors(vec![first_tensor]));
    branch.install(first.clone());
    branch.publish();
    assert!(branch.carried_record().is_some());
    assert_eq!(
        published_tensors(&publication),
        Some((LIFETIME, vec![3.5, 4.5]))
    );

    // Replace with exact float bits including -0.0 and a quiet NaN payload.
    let exact = [f32::from_bits(0x8000_0000), f32::from_bits(0x7fc1_2345)];
    let exact_bits: Vec<u32> = exact.iter().map(|v| v.to_bits()).collect();
    let replacement = Arc::new(NativeGeneration::from_successors(vec![
        Tensor::<f32>::from_array(([2], exact.to_vec()))
            .assured("fixed F32 tensor")
            .into_dyn(),
    ]));
    assert_eq!(branch.replace(&first, replacement.clone()), 1);
    let published = publication.generations.load();
    let carried = published
        .value
        .as_ref()
        .assured("replace publishes the next generation");
    let (_, values) = carried.generation.tensor(0).assured("state tensor");
    assert_eq!(
        values.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
        exact_bits,
        "replace must preserve exact F32 bits"
    );

    // A stale expected generation must not replace or clear the newer generation.
    let stale_replacement = Arc::new(NativeGeneration::from_successors(vec![
        Tensor::<f32>::from_array(([2], vec![99.0, 99.0]))
            .assured("fixed F32 tensor")
            .into_dyn(),
    ]));
    assert_eq!(branch.replace(&first, stale_replacement), 0);
    assert_eq!(branch.clear(Some(&first)), 0);
    assert!(branch.carried_record().is_some());

    // Clearing with the current generation removes the record, resets to INITIALIZE, and publishes None.
    assert_eq!(branch.clear(Some(&replacement)), 1);
    assert!(branch.carried_record().is_none());
    assert_eq!(published_tensors(&publication), None);
    let reset_generation = branch.generation();
    let (_, reset_values) = reset_generation
        .tensor(0)
        .assured("initial tensor available for next message");
    assert_eq!(reset_values, &[0.0, 0.0]);

    // A subsequent checkpoint (e.g. planned move or stop) must keep None published.
    branch.checkpoint();
    assert_eq!(published_tensors(&publication), None);
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_initial_tensor_bytes_follow_competing_branches() {
    nervix_model_harness::shuttle::check_interleavings(|| {
        shuttle::future::block_on(async {
            let memory = nervix_execution::HeldMemory::new();
            let line = memory.line(nervix_models::HeldMemoryHolder::State);
            // Model the two lifetimes without involving their immutable native values.
            let definition = Arc::new(PreparedInitial::new(Vec::new(), &line, 8));
            let other_definition = definition.clone();
            let other_memory = memory.clone();
            let other = nervix_primitives::task::spawn(async move {
                let branch = NativeGeneration::carry_initial(&other_definition);
                assert_eq!(other_memory.report().total_bytes, 8);
                drop(branch);
            });
            let branch = NativeGeneration::carry_initial(&definition);
            assert_eq!(memory.report().total_bytes, 8);
            other.await.expect("the other branch finishes");
            assert_eq!(memory.report().total_bytes, 8);
            drop(branch);
            assert_eq!(memory.report().total_bytes, 0);
        });
    });
}

/// An operator `DELETE` (conditional or unconditional) or `UPDATE` races a model call and its
/// publication on the inferencer branch task. Every change runs between two model calls, a stale
/// captured generation never clobbers a newer model-call generation, a winning `UPDATE` feeds the
/// next model call, and a winning `DELETE` publishes `None` (preserved across checkpoints) so the
/// next model call starts from `INITIALIZE`.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_an_inferencer_state_change_racing_a_model_call_and_publication_keeps_consistent_generations()
 {
    use meticulous::OptionExt as _;
    use nervix_primitives::sync::{CancellationToken, mpsc, oneshot};

    use crate::runtime::{
        entity_gate::{NodeQuiesceCounters, NodeQuiesceWorkGuard},
        state_change::branch::{BranchStateChange, ChangeEnd, change_ticket},
    };

    #[derive(Clone, Copy)]
    enum ChangeKind {
        DeleteUnconditional,
        DeleteConditional,
        Update,
    }

    let make_gen = |values: [f32; 2]| {
        Arc::new(NativeGeneration::from_successors(vec![
            Tensor::<f32>::from_array(([2], values.to_vec()))
                .assured("fixed F32 tensor")
                .into_dyn(),
        ]))
    };
    let initial_tensor = Tensor::<f32>::from_array(([2], vec![1.0_f32, 10.0]))
        .assured("initial tensor")
        .into_dyn();
    let seed = make_gen([10.0, 100.0]);
    let updated = make_gen([50.0, 500.0]);
    let after_initial = make_gen([2.0, 20.0]);
    let after_seed = make_gen([11.0, 110.0]);
    let after_updated = make_gen([51.0, 510.0]);
    let initial_backing = Arc::new(PreparedInitial::new(
        vec![initial_tensor],
        &nervix_execution::HeldMemory::new().line(nervix_models::HeldMemoryHolder::State),
        8,
    ));

    for kind in [
        ChangeKind::DeleteUnconditional,
        ChangeKind::DeleteConditional,
        ChangeKind::Update,
    ] {
        let initial_backing = initial_backing.clone();
        let seed = seed.clone();
        let updated = updated.clone();
        let after_initial = after_initial.clone();
        let after_seed = after_seed.clone();
        let after_updated = after_updated.clone();
        nervix_model_harness::shuttle::check_interleavings(move || {
            let initial_backing = initial_backing.clone();
            let seed = seed.clone();
            let updated = updated.clone();
            let after_initial = after_initial.clone();
            let after_seed = after_seed.clone();
            let after_updated = after_updated.clone();
            shuttle::future::block_on(async move {
                let placement = carried_placement("acme");
                let publication = Arc::new(ReplicatedInferencerState::from_generations(
                    placement,
                    PublishedGenerations::restored(0, None),
                ));
                let mut carried = CarriedState {
                    generation: seed.clone(),
                    initial: initial_backing,
                    has_record: true,
                    publication: publication.clone(),
                    incarnation: 17,
                    snapshot_bytes: 1024,
                    bytes: state_metrics().track_branch(8),
                };
                carried.publish();

                let (cmd_tx, mut cmd_rx) = mpsc::channel::<BranchStateChange>(2);
                let (call_tx, mut call_rx) = mpsc::channel::<oneshot::Sender<f32>>(1);
                let counters = Arc::new(NodeQuiesceCounters::default());

                let branch = nervix_primitives::task::spawn(async move {
                    let (mut cmds_open, mut calls_open) = (true, true);
                    while cmds_open || calls_open {
                        nervix_primitives::task::consume_budget().await;
                        nervix_primitives::select! {
                            biased;
                            cmd = cmd_rx.recv(), if cmds_open => match cmd {
                                Some(change) => change.apply_to_inferencer(&mut carried),
                                None => cmds_open = false,
                            },
                            call = call_rx.recv(), if calls_open => match call {
                                Some(reply) => {
                                    let before = carried.generation();
                                    let (_, vals) = before.tensor(0).assured("state tensor");
                                    let (next, score) = if vals == [1.0, 10.0] {
                                        (after_initial.clone(), 22.0_f32)
                                    } else if vals == [10.0, 100.0] {
                                        (after_seed.clone(), 121.0_f32)
                                    } else if vals == [50.0, 500.0] {
                                        (after_updated.clone(), 561.0_f32)
                                    } else {
                                        panic!("unexpected carried generation: {vals:?}");
                                    };
                                    nervix_primitives::task::yield_now().await;
                                    carried.install(next);
                                    carried.publish();
                                    reply.send(score).assured("caller awaits model call");
                                }
                                None => calls_open = false,
                            },
                        }
                    }
                    // A checkpoint after the branch finishes must preserve None if deleted.
                    carried.checkpoint();
                });

                let operator = nervix_primitives::task::spawn({
                    let cmd_tx = cmd_tx.clone();
                    let counters = counters.clone();
                    let updated = updated.clone();
                    async move {
                        let work = || Arc::new(NodeQuiesceWorkGuard::begin(counters.clone()));
                        let stop = CancellationToken::new();
                        match kind {
                            ChangeKind::DeleteUnconditional => {
                                let (ticket, change) = change_ticket();
                                cmd_tx
                                    .send(BranchStateChange::ClearInferencer {
                                        work: work(),
                                        expected: None,
                                        ticket,
                                    })
                                    .await
                                    .assured("branch accepts clear");
                                change.end(&stop).await
                            }
                            ChangeKind::DeleteConditional => {
                                let (response, captured) = oneshot::channel();
                                cmd_tx
                                    .send(BranchStateChange::CaptureInferencer {
                                        work: work(),
                                        response,
                                    })
                                    .await
                                    .assured("branch accepts capture");
                                let captured = captured
                                    .await
                                    .assured("capture answered")
                                    .assured("branch carries state");
                                nervix_primitives::task::yield_now().await;
                                let (ticket, change) = change_ticket();
                                cmd_tx
                                    .send(BranchStateChange::ClearInferencer {
                                        work: work(),
                                        expected: Some(captured),
                                        ticket,
                                    })
                                    .await
                                    .assured("branch accepts conditional clear");
                                change.end(&stop).await
                            }
                            ChangeKind::Update => {
                                let (response, captured) = oneshot::channel();
                                cmd_tx
                                    .send(BranchStateChange::CaptureInferencer {
                                        work: work(),
                                        response,
                                    })
                                    .await
                                    .assured("branch accepts capture");
                                let captured = captured
                                    .await
                                    .assured("capture answered")
                                    .assured("branch carries state");
                                nervix_primitives::task::yield_now().await;
                                let (ticket, change) = change_ticket();
                                cmd_tx
                                    .send(BranchStateChange::ReplaceInferencer {
                                        work: work(),
                                        expected: captured,
                                        replacement: updated,
                                        ticket,
                                    })
                                    .await
                                    .assured("branch accepts replace");
                                change.end(&stop).await
                            }
                        }
                    }
                });

                let (reply_tx, reply_rx) = oneshot::channel();
                call_tx.send(reply_tx).await.assured("branch accepts call");
                let score = reply_rx.await.assured("call completes");
                let end = operator.await.assured("operator task joins");
                drop(cmd_tx);
                drop(call_tx);
                branch.await.assured("branch task joins");

                let final_published = published_tensors(&publication).map(|(_, v)| v);
                match kind {
                    ChangeKind::DeleteUnconditional => {
                        assert_eq!(end, ChangeEnd::Applied(1));
                        if score == 22.0 {
                            assert_eq!(final_published, Some(vec![2.0, 20.0]));
                        } else {
                            assert_eq!(score, 121.0);
                            assert_eq!(final_published, None);
                        }
                    }
                    ChangeKind::DeleteConditional => match (end, score) {
                        (ChangeEnd::Applied(1), 22.0) => {
                            assert_eq!(final_published, Some(vec![2.0, 20.0]));
                        }
                        (ChangeEnd::Applied(0), 121.0) => {
                            assert_eq!(final_published, Some(vec![11.0, 110.0]));
                        }
                        (ChangeEnd::Applied(1), 121.0) => {
                            assert_eq!(final_published, None);
                        }
                        other => {
                            panic!("inconsistent delete outcome: {other:?}, {final_published:?}")
                        }
                    },
                    ChangeKind::Update => match (end, score) {
                        (ChangeEnd::Applied(1), 561.0) => {
                            assert_eq!(final_published, Some(vec![51.0, 510.0]));
                        }
                        (ChangeEnd::Applied(0), 121.0) => {
                            assert_eq!(final_published, Some(vec![11.0, 110.0]));
                        }
                        (ChangeEnd::Applied(1), 121.0) => {
                            assert_eq!(final_published, Some(vec![50.0, 500.0]));
                        }
                        other => {
                            panic!("inconsistent update outcome: {other:?}, {final_published:?}")
                        }
                    },
                }
            });
        });
    }
}
