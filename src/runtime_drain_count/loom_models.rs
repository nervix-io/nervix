//! Model the synchronous decision to notify. Shuttle checks how the real notification is used.

use meticulous::ResultExt as _;
use nervix_model_harness::{
    InvariantId,
    loom::{explore, spawn},
};
use nervix_primitives::sync::Arc;

use super::{DrainCount, OBSERVED, Ordering};

#[test]
fn loom_a_drain_read_and_a_release_cannot_miss_each_other() {
    explore(
        InvariantId::new("runtime.entity-drain.registration"),
        || {
            let count = Arc::new(DrainCount::default());
            count.add(1);
            let publisher = count.clone();
            let finishing = spawn(move || publisher.withdraw(1) & OBSERVED != 0);
            let observation = count.observe();
            observation.synchronize();
            let read = count.load(Ordering::Acquire);
            let wakes = finishing.join().assured("the publisher completes its work");
            assert!(
                read == 0 || wakes,
                "a drain saw outstanding work but the last release saw no observer"
            );
        },
    );
}
