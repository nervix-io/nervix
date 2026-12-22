//! Layer: harness.
//! Owns: evidence that a loaded session's count is what its load and its pool really hold, against
//! models of known size, however the branches that run it read it.
//! Depends on: the production count, the session options, the inference metric owner and generated
//! models.
//! Must not know: branches, runs of an admitted batch or descriptions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks what a loaded native session is counted to hold"
    )
)]

use std::path::PathBuf;

use nervix_execution::HeldMemory;
use nervix_models::{HeldMemoryHolder, Unit};
use ort::value::Tensor;

use super::{super::OnnxSessionOptions, *};
use crate::metrics::{InferencerStateMetrics, RuntimeMetrics};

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

/// A session loaded and counted on the calling thread as a node loads one, and the held memory of
/// the node it counts in.
struct Loaded {
    session: Session,
    memory: SessionMemory,
    held: HeldMemory,
}

impl Loaded {
    /// The model in `file`, keeping `working_memory`.
    fn load(file: &str, working_memory: InferencerWorkingMemory) -> Self {
        // The test stands for a node, which loaded ONNX Runtime when it started. That also took
        // the memory the library keeps for the whole process, which no session holds.
        let environment = crate::runtime::loaded_onnx_environment();
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/onnx")
            .join(file);
        let held = HeldMemory::new();
        let sessions = held.line(HeldMemoryHolder::Sessions);
        let measure = LoadMeasure::begin(working_memory);
        let mut builder = OnnxSessionOptions::inference(environment, working_memory)
            .assured("the loaded environment builds session options");
        let session = builder
            .commit_from_file(&path)
            .assured("`just generate-test-onnx` wrote the model");
        drop(builder);
        let memory = measure.end(&session, &sessions);
        Self {
            session,
            memory,
            held,
        }
    }

    /// What the node's line for sessions holds now.
    fn line(&self) -> u64 {
        self.held
            .report()
            .bytes_of(HeldMemoryHolder::Sessions)
            .assured("the report has a line for sessions")
    }

    fn pool(&self) -> &SessionPool {
        self.memory.pool().assured("a retained session has a pool")
    }

    /// One admitted job of a branch that scores with the session, as a branch counts it.
    fn job(&self, reads: &mut PoolReads) {
        let taken = PoolReads::begin_job();
        score(&self.session);
        reads.end_job(self.pool(), &self.session, taken);
    }
}

fn score(session: &Session) {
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

/// What the pool of `session` uses now, as ONNX Runtime counts it.
fn pool_in_use(session: &Session) -> u64 {
    let memory = MemoryInfo::new(
        AllocationDevice::CPU,
        0,
        AllocatorType::Arena,
        MemoryType::Default,
    )
    .assured("a CPU arena's memory description is valid");
    let allocator = Allocator::new(session, memory).assured("a retained session has an arena");
    PoolStatistics::read(&allocator)
        .assured("ONNX Runtime reports the arena")
        .bytes(c"InUse")
        .assured("the arena reports what it uses")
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

/// ONNX Runtime reads the table as the model stores it, so its own statistics leave it out; the
/// load's count has it, on the node's line for sessions and for every unit that runs the session.
#[test]
fn a_session_is_counted_with_the_weights_the_library_reads_in_place() {
    for working_memory in [
        InferencerWorkingMemory::Released,
        InferencerWorkingMemory::Retained,
    ] {
        let Loaded {
            session,
            memory,
            held,
        } = Loaded::load("table_score.onnx", working_memory);
        let bytes = memory.count().bytes();
        assert!(
            (TABLE..TABLE + GRAPH).contains(&bytes),
            "{working_memory:?}: {bytes}"
        );
        let line = || {
            held.report()
                .bytes_of(HeldMemoryHolder::Sessions)
                .assured("the report has a line for sessions")
        };
        assert_eq!(line(), bytes, "{working_memory:?}");
        let unit = recorder();
        let used = unit.use_session(memory.count());
        assert_eq!(unit.session_totals().bytes, bytes, "{working_memory:?}");
        drop(used);
        drop(session);
        drop(memory);
        assert_eq!(line(), 0, "{working_memory:?}");
        assert_eq!(unit.session_totals().sessions, 0, "{working_memory:?}");
    }
}

#[test]
fn a_retained_session_is_counted_with_its_pool_and_a_released_one_as_it_was_loaded() {
    let released = Loaded::load("table_score.onnx", InferencerWorkingMemory::Released);
    assert!(
        released.memory.pool().is_none(),
        "a released session has no pool to count"
    );
    let loaded = released.memory.count().bytes();
    score(&released.session);
    assert_eq!(released.memory.count().bytes(), loaded);
    assert_eq!(released.line(), loaded);

    let retained = Loaded::load("table_score.onnx", InferencerWorkingMemory::Retained);
    let loaded = retained.memory.count().bytes();
    let mut reads = PoolReads::default();
    retained.job(&mut reads);
    let after_one = retained.memory.count().bytes();
    assert!(
        after_one >= loaded + TABLE,
        "{loaded} loaded, {after_one} after one run"
    );
    assert_eq!(retained.line(), after_one);
    // The pool never gives memory back, so the count never falls while the session lives.
    for _ in 0..4 {
        retained.job(&mut reads);
        assert!(retained.memory.count().bytes() >= after_one);
        assert_eq!(retained.line(), retained.memory.count().bytes());
    }
}

/// A branch's small jobs share one read of the pool, and the count never lags it by more than the
/// stated precision for each branch.
#[test]
fn jobs_that_take_little_share_one_read_of_the_pool() {
    let loaded = Loaded::load("table_score.onnx", InferencerWorkingMemory::Retained);
    let mut reads = PoolReads::default();
    let take = |reads: &mut PoolReads, bytes: u64| {
        let taken = PoolReads::begin_job();
        drop(std::hint::black_box(Vec::<u8>::with_capacity(
            usize::try_from(bytes).assured("a small block fits a usize"),
        )));
        reads.end_job(loaded.pool(), &loaded.session, taken);
    };
    take(&mut reads, SessionPool::LAG / 2);
    assert!(
        (SessionPool::LAG / 2..SessionPool::LAG).contains(&reads.unread),
        "{}",
        reads.unread
    );
    take(&mut reads, SessionPool::LAG / 2);
    assert_eq!(reads.unread, 0);
}

/// A tensor a run returns lives in the pool of the session that ran it, which counts it, and what
/// the session's runs use at the moment of a read does not change the count: the pool keeps all it
/// took.
#[test]
fn a_tensor_a_run_returns_lives_in_the_pool_whose_count_holds_it() {
    let loaded = Loaded::load("matrix_identity.onnx", InferencerWorkingMemory::Retained);
    let matrix = Tensor::from_array(([2_usize, 3], vec![1.0_f32; 6]))
        .assured("six values fill a tensor of two by three");
    let answer = loaded
        .session
        .run(ort::inputs!["matrix" => matrix])
        .assured("the identity model answers with its input");
    let mut held = Vec::new();
    for (_, value) in answer {
        held.push(value);
    }
    assert!(loaded.pool().read(&loaded.session));
    let while_held = loaded.memory.count().bytes();
    let in_use = pool_in_use(&loaded.session);
    drop(held);
    assert!(
        pool_in_use(&loaded.session) < in_use,
        "the answer was taken from the pool"
    );
    assert!(loaded.pool().read(&loaded.session));
    assert_eq!(loaded.memory.count().bytes(), while_held);
}

/// The pool's count leaves the node's held memory with the last of the session and the tensors
/// its runs returned, which keep the pool.
#[test]
fn the_pools_count_lives_as_long_as_the_session_or_a_tensor_from_it() {
    let loaded = Loaded::load("table_score.onnx", InferencerWorkingMemory::Retained);
    let loaded_bytes = loaded.memory.count().bytes();
    let mut reads = PoolReads::default();
    loaded.job(&mut reads);
    let grown = loaded.memory.count().bytes() - loaded_bytes;
    assert!(grown >= TABLE, "{grown}");
    let pool = StdArc::clone(
        loaded
            .memory
            .pool()
            .assured("a retained session has a pool"),
    );
    let Loaded {
        session,
        memory,
        held,
    } = loaded;
    drop(session);
    drop(memory);
    let line = || {
        held.report()
            .bytes_of(HeldMemoryHolder::Sessions)
            .assured("the report has a line for sessions")
    };
    assert_eq!(line(), grown, "the pool outlives the session's load");
    drop(pool);
    assert_eq!(line(), 0);
}
