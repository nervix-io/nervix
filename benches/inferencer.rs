//! Admission of one inferencer batch, from `INPUTS` through the model to its route's dispatch, and
//! the binding of a branch to its node's session of the model.
//!
//! Layer: harness.
//! - **Owns.** Criterion cases for one-by-one, batched and stateful inference, and for one-by-one
//!   inference in a session that retains its working memory, at three batch sizes; and for the
//!   first branch of a model on a node, which loads the node's session of it, and a later branch,
//!   which binds to that session.
//! - **Depends on.** The production inferencer branch fixture, Criterion and the primitive runtime.
//! - **Must not know.** Model lowering, placement, transport or acknowledgement lifecycles.

use std::{hint::black_box, num::NonZeroUsize};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_server::runtime::inferencer_benchmark::{
    InferencerBenchmark, InferencerBenchmarkCase, InferencerLoadBenchmark, InferencerLoadCase,
};

fn inferencer_admission(criterion: &mut Criterion) {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the benchmark runtime opens");
    let mut group = criterion.benchmark_group("inferencer_admission");
    for (label, case) in [
        ("one_by_one", InferencerBenchmarkCase::OneByOne),
        ("batched", InferencerBenchmarkCase::Batched),
        ("stateful", InferencerBenchmarkCase::Stateful),
        (
            "one_by_one_retained",
            InferencerBenchmarkCase::OneByOneRetained,
        ),
    ] {
        for rows in [1, 64, 1_024] {
            let batch = NonZeroUsize::new(rows).verified("every case admits rows");
            let mut fixture = runtime.block_on(InferencerBenchmark::new(case, batch));
            group.throughput(Throughput::Elements(
                u64::try_from(rows).assured("the row count fits u64"),
            ));
            group.bench_function(BenchmarkId::new(label, rows), |bench| {
                bench.iter(|| black_box(runtime.block_on(fixture.admit())))
            });
            runtime.block_on(fixture.stop());
        }
    }
    group.finish();
}

fn inferencer_session_load(criterion: &mut Criterion) {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the benchmark runtime opens");
    let fixture = runtime.block_on(InferencerLoadBenchmark::new());
    let mut group = criterion.benchmark_group("inferencer_session_load");
    for (label, case) in [
        ("first", InferencerLoadCase::First),
        ("later", InferencerLoadCase::Later),
    ] {
        group.bench_function(label, |bench| {
            bench.iter(|| runtime.block_on(fixture.load(case)))
        });
    }
    group.finish();
}

criterion_group!(benches, inferencer_admission, inferencer_session_load);
criterion_main!(benches);
