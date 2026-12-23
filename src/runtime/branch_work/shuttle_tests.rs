//! Interleavings of a branch's messages with its partition's decisions, over the production count.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::DomainName;
use nervix_primitives::task::spawn;

use super::*;
use crate::runtime::test_fixtures::string_branch_key;

const VIEW: DecidingView = DecidingView(1);
const JOINS: &str = "Shuttle fails the execution when a model task panics, so every join succeeds";

fn explore(check: impl Fn() + Send + Sync + Clone + 'static) {
    check_random(check.clone(), 1_000);
    check_pct(check, 1_000, 3);
}

fn branch() -> BranchWork {
    let clock =
        DomainClockLifecycle::new(DomainName::parse("default").assured("a valid fixture domain"));
    clock.install_held(Timestamp::from_unix_nanos(1));
    let key = string_branch_key("tenant", "acme").assured("one string field forms a concrete key");
    BranchWork::new(key, 7, VIEW, clock)
}

/// Invariant: whichever part of the branch lets go last, a draining branch that has nothing in
/// motion any more is marked and wakes whoever looks for it, and neither happens while something
/// still is.
#[test]
fn shuttle_a_draining_branch_is_found_finished_once_its_last_message_ends() {
    explore(|| {
        shuttle::future::block_on(async {
            let branch = branch();
            let looking = Arc::new(Notify::new());
            let message = branch
                .start(WorkOrigin::Accepted)
                .assured("the branch lives");
            let output = branch
                .start(WorkOrigin::Generated)
                .assured("the branch lives");
            let deciding = branch.clone();
            let woken_here = looking.clone();
            let draining = spawn(async move {
                deciding.decide(VIEW, BranchStanding::Draining(woken_here));
            });
            let next_part = branch.clone();
            let handing_on = spawn(async move {
                let taken = next_part.carry_on(message.origin());
                drop(message);
                nervix_primitives::task::yield_now().await;
                drop(taken);
            });
            let delivering = spawn(async move { drop(output) });
            draining.await.assured(JOINS);

            // The owner asks once after it decided, and hears of a branch that was not done then.
            let read = branch.read();
            assert!(read.draining);
            if read.accepted || read.generated {
                looking.notified().await;
                assert!(branch.take_finished());
            }
            let read = branch.read();
            assert!(
                !read.accepted && !read.generated,
                "a finished branch starts nothing new"
            );
            handing_on.await.assured(JOINS);
            delivering.await.assured(JOINS);
        });
    });
}

/// Invariant: a part that waits for its branch to live again, or to end, reads the decision that
/// ends the wait, wherever that decision lands.
#[test]
fn shuttle_a_part_that_waits_for_its_branch_hears_the_next_decision() {
    explore(|| {
        shuttle::future::block_on(async {
            let branch = branch();
            branch.decide(VIEW, BranchStanding::Draining(Arc::default()));
            let generator = branch.clone();
            let resuming = spawn(async move {
                generator.lives().await;
            });
            let session = branch.clone();
            let ending = spawn(async move {
                session.ends().await;
                assert!(session.start(WorkOrigin::Generated).is_none());
            });
            let deciding = branch.clone();
            let partition = spawn(async move {
                deciding.decide(VIEW, BranchStanding::Living);
            });
            resuming.await.assured(JOINS);
            partition.await.assured(JOINS);
            branch.decide(VIEW, BranchStanding::Removed);
            ending.await.assured(JOINS);
        });
    });
}
