//! A processor unit that brought its branches back shares the list that names them.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a unit which restored its list of branches holds it for its replicas and
//!   hands it to one that lacks it, before any of its branches changes.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor
//!   loop and the owner's answer to a replica.
//! - **Must not know.** How a replica stores a copy, or why a unit was given one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::StateInspectionBranchSelection;

use super::*;

/// The number of the list the unit left in the store.
const LIST: u64 = 5;

/// A replica copies the state of a branch only once it holds a list that names the branch. A unit
/// that starts over reads its list from the store. With the same two branches going on, the list
/// does not change, so a replica assigned from now on can learn it only if the unit hands out the
/// one it restored.
#[nervix_primitives::test]
async fn a_unit_hands_the_list_it_restored_to_a_replica_that_lacks_it() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            LIST,
            &[
                OpenBranch {
                    key: alpha.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    // The unit refuses to name its branches until all of them are back.
    timeout(WAIT, async {
        while processor
            .inspected_branches(StateInspectionBranchSelection::All)
            .await
            .is_err()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unit brings its branches back");

    let list = branch_lru_placement(&runtime, &domain, &fixture.template)
        .expect("the unit's list is placed");
    let answered = runtime
        .capture_state_checkpoint(&list, None)
        .await
        .expect("the unit's node answers the replica");
    let answered = answered.map(|list| list.lsm());
    let offered = offered_branches(&fixture, &runtime, &domain);
    processor.stop().await;

    assert_eq!(answered, Some(LIST), "the replica gets the restored list");
    let both = [&alpha, &beta].map(|branch| {
        let key = branch.as_ref().expect("the fixture's branches have keys");
        key.as_str().to_string()
    });
    assert_eq!(
        offered,
        Some(BTreeSet::from(both)),
        "an offer to the replicas names the restored list"
    );
}
