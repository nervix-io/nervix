//! Layer: harness.
//! Owns: evidence that a session's count is what its load and its pool really hold, against models
//! of known size.
//! Depends on: the production count, the session options, the inference metric owner and generated
//! models.
//! Must not know: branches, runs of an admitted batch or descriptions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks what a native session is counted to hold")
)]

use std::path::PathBuf;

use nervix_execution::HeldMemory;
use nervix_models::{HeldMemoryHolder, Unit};
use ort::value::Tensor;

use super::{super::OnnxSessionOptions, *};
use crate::metrics::RuntimeMetrics;

const MIB: u64 = 1024 * 1024;
/// The weights of the table model, and the matrix one of its runs computes.
const TABLE: u64 = 4 * MIB;
/// The most a small session holds beside its weights: its graph and kernels.
const GRAPH: u64 = MIB / 2;

fn recorder() -> InferencerStateMetrics {
    let domain = "observations".parse().assured("the domain is valid");
    let name = "scoring".parse().assured("the inferencer is valid");
    RuntimeMetrics::default().inferencer_state_metrics(&domain, &name, Unit::SINGLE, None)
}

/// A measured load of the model in `file`, on the calling thread.
fn measured(file: &str, working_memory: InferencerWorkingMemory) -> (Session, MeasuredLoad) {
    // The test stands for a node, which loaded ONNX Runtime when it started. That also took the
    // memory the library keeps for the whole process, which no session holds.
    let environment = crate::runtime::loaded_onnx_environment();
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/onnx")
        .join(file);
    let measure = LoadMeasure::begin(working_memory);
    let session = OnnxSessionOptions::inference(environment, working_memory)
        .assured("the loaded environment builds session options")
        .commit_from_file(&path)
        .assured("`just generate-test-onnx` wrote the model");
    let load = measure.end(&session);
    (session, load)
}

/// A session of the model in `file` that shares nothing, so it counts all its load left as its own.
fn load(
    file: &str,
    working_memory: InferencerWorkingMemory,
    metrics: &InferencerStateMetrics,
) -> (Session, SessionMemory) {
    let (session, load) = measured(file, working_memory);
    let sessions = HeldMemory::new().line(HeldMemoryHolder::Sessions);
    (session, load.into_own(metrics, &sessions))
}

fn score(session: &mut Session) {
    let features = Tensor::from_array(([2_usize], vec![3.0_f32, 30.0]))
        .assured("two values fill a tensor of two");
    let answer = session
        .run(ort::inputs!["features" => features])
        .assured("the table model scores whole features");
    let (_, score) = answer["score"]
        .try_extract_tensor::<f32>()
        .assured("the score is an F32 tensor");
    assert_eq!(score, [66.0]);
}

/// The count rests on this: a C library's allocation is one the process allocator counts.
#[test]
fn a_native_allocation_is_counted_by_the_process_allocator() {
    let count = LoadCount::begin();
    let bytes = 3 * MIB;
    // SAFETY: the block is released below and never read.
    let block = unsafe { libc::malloc(usize::try_from(bytes).assured("3 MiB fits a usize")) };
    // An optimized build would otherwise remove a block nothing uses, and the count with it.
    let block = std::hint::black_box(block);
    assert!(!block.is_null());
    let kept = count.kept();
    assert!((bytes..bytes + GRAPH).contains(&kept), "{kept}");
    // SAFETY: `malloc` returned this block and nothing released it yet.
    unsafe { libc::free(block) };
    assert!(count.kept() < GRAPH, "{}", count.kept());
}

/// ONNX Runtime reads the table as the model stores it, so its own statistics leave it out.
#[test]
fn a_session_is_counted_with_the_weights_the_library_reads_in_place() {
    for working_memory in [
        InferencerWorkingMemory::Released,
        InferencerWorkingMemory::Retained,
    ] {
        let metrics = recorder();
        let (session, memory) = load("table_score.onnx", working_memory, &metrics);
        let totals = metrics.session_totals();
        assert_eq!(totals.sessions, 1);
        assert!(
            (TABLE..TABLE + GRAPH).contains(&totals.bytes),
            "{working_memory:?}: {}",
            totals.bytes
        );
        drop(session);
        drop(memory);
        let totals = metrics.session_totals();
        assert_eq!(
            (totals.sessions, totals.bytes),
            (0, 0),
            "{working_memory:?}"
        );
    }
}

#[test]
fn a_retained_session_is_counted_with_its_pool_and_a_released_one_as_it_was_loaded() {
    let released = recorder();
    let (mut session, mut memory) = load(
        "table_score.onnx",
        InferencerWorkingMemory::Released,
        &released,
    );
    let loaded = released.session_totals().bytes;
    let job = memory.begin_job();
    assert!(job.is_none(), "a released session has no pool to count");
    score(&mut session);
    memory.end_job(&session, job);
    assert_eq!(released.session_totals().bytes, loaded);

    let retained = recorder();
    let (mut session, mut memory) = load(
        "table_score.onnx",
        InferencerWorkingMemory::Retained,
        &retained,
    );
    let loaded = retained.session_totals().bytes;
    let job = memory.begin_job();
    score(&mut session);
    memory.end_job(&session, job);
    let after_one = retained.session_totals().bytes;
    assert!(
        after_one >= loaded + TABLE,
        "{loaded} loaded, {after_one} after one run"
    );
    // The pool never gives memory back, so the count never falls while the session lives.
    for _ in 0..4 {
        let job = memory.begin_job();
        score(&mut session);
        memory.end_job(&session, job);
        assert!(retained.session_totals().bytes >= after_one);
    }
}

/// The first session of a model gives its whole load to the model's count: the weights it read and
/// the session's graph and kernels with them. The session then counts only its pool, on the node's
/// line for sessions as in its unit's figures, and both leave with it.
#[test]
fn the_first_session_of_a_model_gives_its_load_to_the_model_and_counts_only_its_pool() {
    for working_memory in [
        InferencerWorkingMemory::Released,
        InferencerWorkingMemory::Retained,
    ] {
        let held = HeldMemory::new();
        let sessions = held.line(HeldMemoryHolder::Sessions);
        let line = || {
            held.report()
                .bytes_of(HeldMemoryHolder::Sessions)
                .assured("the report has a line for sessions")
        };
        let metrics = recorder();
        let (mut session, load) = measured("table_score.onnx", working_memory);
        let (mut memory, model) = load.into_model(&metrics, &sessions);
        assert!(
            (TABLE..TABLE + GRAPH).contains(&model),
            "{working_memory:?}: {model}"
        );
        let own = metrics.session_totals().bytes;
        assert!(own < GRAPH, "{working_memory:?}: {own}");
        assert_eq!(line(), own, "{working_memory:?}");
        let job = memory.begin_job();
        score(&mut session);
        memory.end_job(&session, job);
        assert_eq!(line(), metrics.session_totals().bytes, "{working_memory:?}");
        drop(session);
        drop(memory);
        assert_eq!(line(), 0, "{working_memory:?}");
        assert_eq!(metrics.session_totals().sessions, 0, "{working_memory:?}");
    }
}

/// Small jobs share one read of the pool, and the count never lags it by more than the stated
/// precision.
#[test]
fn jobs_that_take_little_share_one_read_of_the_pool() {
    let metrics = recorder();
    let (session, mut memory) = load(
        "table_score.onnx",
        InferencerWorkingMemory::Retained,
        &metrics,
    );
    let unread = |memory: &SessionMemory| {
        memory
            .pool
            .as_ref()
            .assured("a retained session has a pool")
            .unread
    };
    let take = |memory: &mut SessionMemory, bytes: u64| {
        let job = memory.begin_job();
        drop(std::hint::black_box(Vec::<u8>::with_capacity(
            usize::try_from(bytes).assured("a small block fits a usize"),
        )));
        memory.end_job(&session, job);
    };
    take(&mut memory, SessionPool::LAG / 2);
    let first = unread(&memory);
    assert!(
        (SessionPool::LAG / 2..SessionPool::LAG).contains(&first),
        "{first}"
    );
    take(&mut memory, SessionPool::LAG / 2);
    assert_eq!(unread(&memory), 0);
}

/// A tensor the branch still holds is in use, not kept for a later run: carried state is counted as
/// the branch's state and not a second time with its session.
#[test]
fn a_tensor_still_held_is_not_counted_with_the_pool_it_came_from() {
    let metrics = recorder();
    let (mut session, mut memory) = load(
        "matrix_identity.onnx",
        InferencerWorkingMemory::Retained,
        &metrics,
    );
    let matrix = Tensor::from_array(([2_usize, 3], vec![1.0_f32; 6]))
        .assured("six values fill a tensor of two by three");
    let answer = session
        .run(ort::inputs!["matrix" => matrix])
        .assured("the identity model answers with its input");
    let mut held = Vec::new();
    for (_, value) in answer {
        held.push(value);
    }
    memory.recount(&session);
    let while_held = metrics.session_totals().bytes;
    drop(held);
    memory.recount(&session);
    assert!(metrics.session_totals().bytes > while_held);
}
