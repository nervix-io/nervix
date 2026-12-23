//! Model the synchronous decision to notify. Shuttle checks how the real notification is used.

use meticulous::ResultExt as _;
use nervix_model_harness::{
    InvariantId,
    loom::{explore, spawn},
};
use nervix_primitives::sync::{Arc, atomic::AtomicBool};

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

/// A drain publishes something a unit must not work against, such as the unit's freeze, and then
/// updates the count without changing it. A unit counts the work it starts before it looks for what
/// the drain published. The flag stands for that publication. It orders nothing itself, so only the
/// two updates of the count keep both sides from missing each other.
#[test]
fn loom_counted_work_shows_in_a_drains_reading_or_sees_what_the_drain_published() {
    explore(InvariantId::new("runtime.entity-drain.own-work"), || {
        let count = Arc::new(DrainCount::default());
        let published = Arc::new(AtomicBool::new(false));
        let (working, looking) = (count.clone(), published.clone());
        let unit = spawn(move || {
            working.add(1);
            looking.load(Ordering::Relaxed)
        });
        published.store(true, Ordering::Relaxed);
        count.synchronize();
        let read = count.load(Ordering::Acquire);
        let stopped = unit
            .join()
            .assured("the unit only counts its work and looks");
        assert!(
            read != 0 || stopped,
            "a drain missed the work of a unit that missed what the drain had published"
        );
    });
}
