//! Layer: harness.
//! Owns: evidence that one key has at most one loaded copy, which concurrent first uses share and
//! the last user releases.
//! Depends on: the production shared loads and the primitive boundary's tasks.
//! Must not know: models, guests or what a copy holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the shared loads of a node")
)]

use meticulous::{OptionExt as _, ResultExt as _};

use super::*;

/// What a test loads: a number, and how many loads made one.
#[derive(Debug, PartialEq, Eq)]
struct Value(u32);

fn loaded(acquired: Acquired<u8, Value>) -> StdArc<Shared<u8, Value>> {
    match acquired {
        Acquired::Loaded(copy) => copy,
        Acquired::Load(loading) => loading.complete(Value(1)),
    }
}

#[nervix_primitives::test]
async fn the_first_use_loads_and_a_later_use_takes_the_same_copy() {
    let loads = SharedLoads::<u8, Value>::default();
    let Acquired::Load(loading) = loads.acquire(&7).await else {
        panic!("the first use of a key loads it");
    };
    let first = loading.complete(Value(1));
    let Acquired::Loaded(second) = loads.acquire(&7).await else {
        panic!("a later use takes the loaded copy");
    };
    assert!(StdArc::ptr_eq(&first, &second));
    assert_eq!(second.value(), &Value(1));
    let other = loaded(loads.acquire(&8).await);
    assert!(
        !StdArc::ptr_eq(&first, &other),
        "each key has a copy of its own"
    );
}

#[nervix_primitives::test]
async fn the_last_user_releases_the_copy_and_a_later_use_loads_again() {
    let loads = SharedLoads::<u8, Value>::default();
    let first = loaded(loads.acquire(&7).await);
    let second = loads
        .loaded(&7)
        .verified("the copy is loaded while a user holds it");
    drop(first);
    assert!(loads.loaded(&7).is_some(), "a user still holds the copy");
    drop(second);
    assert!(
        loads.loaded(&7).is_none(),
        "the last user released the copy"
    );
    assert!(loads.slots.is_empty(), "the released copy leaves no entry");
    let Acquired::Load(loading) = loads.acquire(&7).await else {
        panic!("a use after the release loads the key again");
    };
    drop(loading.complete(Value(2)));
    assert!(loads.slots.is_empty());
}

#[nervix_primitives::test]
async fn a_load_that_ends_without_a_copy_leaves_the_key_to_the_next_use() {
    let loads = SharedLoads::<u8, Value>::default();
    let Acquired::Load(loading) = loads.acquire(&7).await else {
        panic!("the first use of a key loads it");
    };
    drop(loading);
    assert!(loads.slots.is_empty(), "a failed load leaves no entry");
    let Acquired::Load(loading) = loads.acquire(&7).await else {
        panic!("the next use loads the key itself");
    };
    let copy = loading.complete(Value(2));
    assert_eq!(copy.value(), &Value(2));
}

#[nervix_primitives::test]
async fn a_use_that_arrives_while_a_load_runs_waits_for_its_copy() {
    let loads = SharedLoads::<u8, Value>::default();
    let Acquired::Load(loading) = loads.acquire(&7).await else {
        panic!("the first use of a key loads it");
    };
    let waiting = loads.clone();
    let waiter = nervix_primitives::task::spawn(async move {
        match waiting.acquire(&7).await {
            Acquired::Loaded(copy) => copy,
            Acquired::Load(_) => panic!("the waiter takes the copy the load left"),
        }
    });
    nervix_primitives::task::yield_now().await;
    let copy = loading.complete(Value(1));
    let taken = waiter.await.verified("the waiter returns the copy");
    assert!(StdArc::ptr_eq(&copy, &taken));
}

#[cfg(feature = "shuttle")]
mod shuttle_tests {
    use super::*;

    /// However the uses of one key interleave, exactly one of them loads it, and every one of them
    /// ends up with that one copy.
    #[test]
    fn shuttle_concurrent_first_uses_of_a_key_share_one_load() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            shuttle::future::block_on(async {
                let loads = SharedLoads::<u8, Value>::default();
                let counted = StdArc::new(nervix_primitives::sync::atomic::AtomicU32::new(0));
                let mut uses = Vec::new();
                for _ in 0..3 {
                    let loads = loads.clone();
                    let counted = StdArc::clone(&counted);
                    uses.push(nervix_primitives::task::spawn(async move {
                        match loads.acquire(&7).await {
                            Acquired::Loaded(copy) => copy,
                            Acquired::Load(loading) => {
                                nervix_primitives::task::yield_now().await;
                                let number = counted.fetch_add(
                                    1,
                                    nervix_primitives::sync::atomic::Ordering::SeqCst,
                                );
                                loading.complete(Value(number))
                            }
                        }
                    }));
                }
                let mut copies = Vec::new();
                for usage in uses {
                    copies.push(usage.await.verified("every use returns a copy"));
                }
                assert_eq!(
                    counted.load(nervix_primitives::sync::atomic::Ordering::SeqCst),
                    1,
                    "one load serves every concurrent first use"
                );
                for copy in &copies {
                    assert!(StdArc::ptr_eq(copy, &copies[0]));
                }
                drop(copies);
                assert!(loads.slots.is_empty(), "the last user released the copy");
            });
        });
    }

    /// A load that ends without a copy, racing another use of its key, hands the key to that use,
    /// which loads it: no use waits for a load that will never come.
    #[test]
    fn shuttle_a_withdrawn_load_hands_its_key_to_a_waiting_use() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            shuttle::future::block_on(async {
                let loads = SharedLoads::<u8, Value>::default();
                let Acquired::Load(withdrawn) = loads.acquire(&7).await else {
                    panic!("the first use of a key loads it");
                };
                let waiting = loads.clone();
                let waiter = nervix_primitives::task::spawn(async move {
                    match waiting.acquire(&7).await {
                        Acquired::Loaded(copy) => copy,
                        Acquired::Load(loading) => loading.complete(Value(2)),
                    }
                });
                let withdrawing = nervix_primitives::task::spawn(async move {
                    nervix_primitives::task::yield_now().await;
                    drop(withdrawn);
                });
                withdrawing.await.verified("the withdrawal ends");
                let copy = waiter.await.verified("the waiting use gets a copy");
                assert_eq!(copy.value(), &Value(2));
            });
        });
    }

    /// The last user's release racing a new use of the key leaves the map naming no released
    /// copy: the new use either takes the copy before it is released or loads a new one.
    #[test]
    fn shuttle_a_release_racing_a_new_use_never_leaves_a_released_copy_named() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            shuttle::future::block_on(async {
                let loads = SharedLoads::<u8, Value>::default();
                let first = loaded(loads.acquire(&7).await);
                let releasing = nervix_primitives::task::spawn(async move {
                    drop(first);
                });
                let using = loads.clone();
                let user =
                    nervix_primitives::task::spawn(async move { loaded(using.acquire(&7).await) });
                releasing.await.verified("the release ends");
                let copy = user.await.verified("the new use gets a copy");
                assert!(
                    loads
                        .loaded(&7)
                        .is_some_and(|named| StdArc::ptr_eq(&named, &copy)),
                    "the map names the copy its user holds"
                );
                drop(copy);
                assert!(loads.slots.is_empty());
            });
        });
    }
}
