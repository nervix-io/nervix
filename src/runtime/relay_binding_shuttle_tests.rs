//! Races over which part of a relay a branch's sender finds.
//!
//! Layer: test harness.
//!
//! - **Owns.** Races of a binding with another one, with the end and the return of its branch, with the
//!   last use of a part that belongs to no branch, with the partition's next service, with a
//!   capacity change and with the drop of the relay.
//! - **Depends on.** The production relay boundary, partition service and branch parts, and the
//!   primitive and model boundaries.
//! - **Must not know.** Sockets, gates, how a publication crosses nodes or what a batch holds.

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

use nervix_interconnect::BranchDecisionKind;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::thread;
use nervix_relay_channel::TryTake;

use super::*;
use crate::runtime::parametrizer_partition::TestBranchPartition;

const JOINS: &str = "Shuttle fails an execution when a model thread panics";

fn acme() -> BranchKey {
    string_branch_key("tenant", "acme").assured("one string field forms a key")
}

/// A relay with one place per branch, whose branches the table of one parametrizer decides.
struct FollowingRelay {
    runtime: Runtime,
    services: Arc<RelayBoundaryServices>,
    partition: TestBranchPartition,
}

impl FollowingRelay {
    /// The table holds `acme` in the lifetime `held`, or no branch at all.
    fn holding(held: Option<u64>) -> Self {
        let runtime = Runtime::default();
        let domain = named("default");
        let parametrizer = named("by_tenant");
        let partition = runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            named("node-1"),
            held.map(|incarnation| (acme(), incarnation)),
        );
        let services = test_services_of(RelayBoundaryFanout::parametrized_with_capacity(
            &runtime,
            &domain,
            &parametrizer,
            &named("orders"),
            NonZeroUsize::MIN,
        ));
        Self {
            runtime,
            services,
            partition,
        }
    }

    /// Binds a sender of `acme` that works in the lifetime `incarnation`, or knows of none.
    fn bind(&self, incarnation: Option<u64>) -> PartUse {
        self.services
            .bind_part(&Some(acme()), incarnation)
            .assured("the partition is installed here")
    }

    /// The same on a thread of its own.
    fn bind_meanwhile(&self, incarnation: Option<u64>) -> thread::JoinHandle<PartUse> {
        let services = self.services.clone();
        thread::spawn(move || {
            services
                .bind_part(&Some(acme()), incarnation)
                .assured("the partition is installed here")
        })
    }

    /// Whether the relay still has the part for batches whose branches are gone.
    fn has_part_after_branches(&self) -> bool {
        let unit = self
            .services
            .unit(Unit::SINGLE)
            .assured("a parametrizer without partitions has one unit");
        let branches = unit
            .branches()
            .assured("a parametrized relay follows its branches");
        branches.after_branches.lock().is_some()
    }
}

/// Whether the partition's service on this node still has anything of `acme`.
fn has_branch(partition: &TestBranchPartition) -> bool {
    partition.service.view.load().parts(&acme()).is_some()
}

/// Two senders meet a branch at once, one that works in its lifetime and one that asks this node
/// for it. Both send into the same part.
#[test]
fn shuttle_senders_that_bind_at_once_share_one_part() {
    check_interleavings(|| {
        let relay = FollowingRelay::holding(Some(1));
        let senders = [Some(1), None].map(|incarnation| relay.bind_meanwhile(incarnation));
        let [first, second] = senders.map(|sender| sender.join().assured(JOINS));
        assert!(first.part().same(second.part()));
        assert_eq!(first.part().incarnation(), Some(1));
    });
}

/// A sender binds while its branch ends and the branch's last other user leaves. The part it gets
/// still takes its batch, whoever comes next meets the same part, and nothing of the branch is left
/// once nobody uses it.
#[test]
fn shuttle_a_binding_racing_its_branchs_end_gets_a_part_that_takes_its_batch() {
    for incarnation in [Some(1), None] {
        check_interleavings(move || {
            let relay = FollowingRelay::holding(Some(1));
            let last = relay.bind(None);
            let sender = relay.bind_meanwhile(incarnation);
            let leaver = thread::spawn(move || drop(last));
            relay
                .partition
                .publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
            let used = sender.join().assured(JOINS);
            leaver.join().assured(JOINS);

            assert!(matches!(used.part().try_take_turn(), TryTake::Reserved(_)));
            assert!(relay.bind(incarnation).part().same(used.part()));
            drop(used);
            assert!(!has_branch(&relay.partition));
            assert!(!relay.has_part_after_branches());
        });
    }
}

/// A sender of the ended branch binds while the key's next branch begins. Each of the two keeps a
/// part of its own, and the ended one goes with its last use.
#[test]
fn shuttle_a_binding_racing_the_return_of_its_key_keeps_the_two_branches_apart() {
    check_interleavings(|| {
        let relay = FollowingRelay::holding(Some(1));
        let sender = relay.bind_meanwhile(Some(1));
        relay
            .partition
            .publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
        relay
            .partition
            .publish(3, [(acme(), 3, BranchDecisionKind::Create)]);
        let returned = relay.bind(None);
        let former = sender.join().assured(JOINS);

        assert_eq!(former.part().incarnation(), Some(1));
        assert_eq!(returned.part().incarnation(), Some(3));
        assert!(relay.bind(Some(1)).part().same(former.part()));
        let former = {
            let part = former.part().clone();
            drop(former);
            part
        };
        assert!(former.begin_use().is_none());
        assert!(relay.bind(None).part().same(returned.part()));
        drop(returned);
        relay
            .partition
            .publish(4, [(acme(), 3, BranchDecisionKind::Remove)]);
        assert!(!has_branch(&relay.partition));
    });
}

/// Batches of branches that are gone share one part for as long as one of them is under way. One
/// that comes as the last of them leaves gets the part whoever comes next meets too.
#[test]
fn shuttle_a_late_batch_racing_the_last_one_before_it_never_gets_a_part_that_left() {
    check_interleavings(|| {
        let relay = FollowingRelay::holding(None);
        let last = relay.bind(None);
        let leaver = thread::spawn(move || drop(last));
        let sender = relay.bind_meanwhile(None);
        leaver.join().assured(JOINS);
        let used = sender.join().assured(JOINS);

        assert!(relay.bind(None).part().same(used.part()));
        drop(used);
        assert!(!relay.has_part_after_branches());
    });
}

/// A schedule puts the partition's next service in the place of the one a sender is binding through.
/// The part the sender gets is the one the next service holds, and it knows what the next owner's
/// table says about its branch.
#[test]
fn shuttle_a_binding_racing_the_partitions_next_service_gets_the_part_that_one_holds() {
    for goes_on in [true, false] {
        check_interleavings(move || {
            let relay = FollowingRelay::holding(Some(1));
            let sender = relay.bind_meanwhile(Some(1));
            let next = relay
                .partition
                .succeed(&relay.runtime, 2, goes_on.then(|| (acme(), 1)));
            let used = sender.join().assured(JOINS);

            assert!(relay.bind(Some(1)).part().same(used.part()));
            let part = used.part().clone();
            drop(used);
            assert_eq!(part.begin_use().is_some(), goes_on);
            assert_eq!(has_branch(&next), goes_on);
        });
    }
}

/// `ALTER RELAY … SET CAPACITY` applies while a sender binds. The part the sender gets has the new
/// capacity, whether the change found it or came before it.
#[test]
fn shuttle_a_binding_racing_a_capacity_change_gets_a_part_of_the_new_capacity() {
    for held in [Some(1), None] {
        check_interleavings(move || {
            let relay = FollowingRelay::holding(held);
            let sender = relay.bind_meanwhile(held);
            let capacity = nonzero_ext::nonzero!(3_usize);
            relay.services.fanout.set_capacity(capacity);
            let used = sender.join().assured(JOINS);
            assert_eq!(used.part().usage().capacity, capacity);
        });
    }
}

/// A `DROP` destroys the relay while a sender binds. The part the sender gets ended with the relay,
/// so nothing waits in it, and the relay leaves nothing behind in the branch.
#[test]
fn shuttle_a_binding_racing_a_drop_gets_a_part_that_ended_with_the_relay() {
    for held in [Some(1), None] {
        check_interleavings(move || {
            let relay = FollowingRelay::holding(held);
            let sender = relay.bind_meanwhile(held);
            relay.services.mark_dropped();
            relay.services.fanout.end_execution(RelayEnd::Dropped);
            let used = sender.join().assured(JOINS);

            for part in [used.part(), relay.bind(held).part()] {
                assert_eq!(part.ended(), Some(RelayEnd::Dropped));
            }
            let orders = NodeRef::new(ModelKind::Relay, named::<ModelName>("orders"));
            let parts = relay.partition.service.view.load().parts(&acme());
            assert!(parts.is_none_or(|parts| parts.relay_part(&orders).is_none()));
            assert!(!relay.has_part_after_branches());
        });
    }
}
