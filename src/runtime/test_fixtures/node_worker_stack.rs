//! The room a node's runtime workers give the tasks of a graph, for the tests that run such tasks.
//!
//! Layer: test harness.
//! - **Owns.** Running a whole test, with every task it starts, on one thread that has the stack of
//!   a node's runtime worker.
//! - **Depends on.** The stack size a node declares for its runtime workers.
//! - **Must not know.** What a test runs there.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::future::Future;

use meticulous::ResultExt as _;

/// Runs `test`, and every task it starts, on a thread with the stack a node gives each of its own
/// runtime workers, which run the tasks of its graphs. An unoptimized build keeps a copy of every
/// future a task's loop awaits in the frame of that loop. The loops of an emitter and of a
/// processor then leave too little of a test thread's stack for the programs and error arms a batch
/// runs.
pub(in crate::runtime) fn on_a_node_worker_stack(test: impl Future<Output = ()> + Send + 'static) {
    let stack = usize::try_from(nervix_execution::RuntimeThreadStackSize::default_bytes().as_u64())
        .assured("the declared worker stack fits the address space");
    let worker = nervix_primitives::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || {
            nervix_primitives::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .assured("the test runtime starts")
                .block_on(test);
        })
        .assured("the thread of the test starts");
    assert!(
        worker.join().is_ok(),
        "the test failed on its own thread, which reported why"
    );
}
