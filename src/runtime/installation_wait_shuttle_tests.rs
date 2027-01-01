//! Races of an installation that waits for work in hand with the work it waits for.
//!
//! Layer: test harness.
//!
//! - **Owns.** That a batch which stands in the way of an installation learns of its wait whenever
//!   that begins, and that the installation finds a batch its unit takes at that moment.
//! - **Depends on.** The production waits and counters of a node without a transport, and the
//!   primitive and model boundaries.
//! - **Must not know.** What a batch holds, where it goes or how a change is planned.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the test harness creates and ends independent production owners"
    )
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::task;

use super::*;

const JOINS: &str = "Shuttle fails an execution when a model task panics";

/// The installation waits for the batch and the batch for the installation's next route. The batch
/// lets go whichever of them comes first, and although other waits of the node come and go beside
/// this one.
#[test]
fn shuttle_a_batch_in_the_way_of_an_installation_always_learns_of_its_wait() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = named::<DomainName>("default");
            let batch = {
                let runtime = runtime.clone();
                let domain = domain.clone();
                task::spawn(async move { runtime.installation_waits_for_work(&domain).await })
            };
            let others = {
                let runtime = runtime.clone();
                let domain = domain.clone();
                task::spawn(async move {
                    drop(runtime.wait_for_busy_end(&domain));
                    drop(runtime.wait_for_busy_end(&named("elsewhere")));
                })
            };
            let waiting = runtime.wait_for_busy_end(&domain);
            batch.await.assured(JOINS);
            drop(waiting);
            others.await.assured(JOINS);

            assert!(
                runtime.inner.busy_ends.borrow().by_domain.is_empty(),
                "the node says no longer that it waits"
            );
        });
    });
}

/// A batch passes from the unread ones into the unit's hand while the installation looks at both. It
/// is in one of them at every moment, so the installation knows that it waits for work.
#[test]
fn shuttle_an_installation_finds_the_batch_its_unit_takes_meanwhile() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let node = NodeRef::new(ModelKind::Junction, named::<ModelName>("ending"));
            let unit =
                DomainNodeUnitRef::new(node.clone().in_domain(&named("default")), Unit::SINGLE);
            let counters = runtime.node_quiesce_counters(&unit.entity.domain, node);
            let relay = ReadersOnlyRelay::with_capacity(NonZeroUsize::MIN);
            let mut input = relay.new_reader();
            let _reading = NodeQuiesceInputs::register(
                counters.clone(),
                [(named::<RelayName>("orders"), input.backlog())],
            );
            relay.publish(quiesce_test_batch()).await;

            let taking = task::spawn(async move { input.try_recv_with_quiesce(Some(&counters)) });
            assert!(
                runtime.wait_for_unit_end(&unit).is_some(),
                "the unit has the batch before it, in its hand or both"
            );
            let RelayTryRecv::Batch((batch, work)) = taking.await.assured(JOINS) else {
                panic!("the relay keeps the batch for its reader");
            };
            batch.ack_success();
            drop(work);

            assert!(
                runtime.wait_for_unit_end(&unit).is_none(),
                "the unit has nothing left"
            );
        });
    });
}
