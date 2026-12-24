//! What a node knows of a partition's branches while their list goes from one owner to the next.
//!
//! Layer: test harness.
//! - **Owns.** Tests of what a swap names for each partition, what a node then decides about a
//!   branch whose present owner does not answer, and whom it tells of that branch's activity.
//! - **Depends on.** The production partition services and request handlers of two nodes over
//!   authenticated loopback transports.
//! - **Must not know.** Which parts a swap stops, or what a unit does with the batch it asks for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use meticulous::ResultExt as _;
use nervix_interconnect::{BranchExchangeRefusal, BranchOwnershipResponse};
use nervix_models::{
    NodeEndpoint, ParametrizerPartitionEpoch, ResolvedParametrizerPartitions, ScheduledDomain,
};
use nervix_primitives::{
    sync::atomic::{AtomicUsize, Ordering},
    time::timeout,
};
use nonzero_ext::nonzero;

use super::{
    succession::NamedPartitionSuccessions,
    tests::{at, tenant},
    *,
};
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::test_fixtures::{
        attach_loopback_cluster_over, domain, install_unpaced_test_domain, named,
        schedule_parametrizer, scheduled_single_partition,
    },
};

/// The node whose swap takes the partition from its present owner.
const HERE: &str = "node-1";

/// The other node that is left, which most tests make the next owner.
const NEXT: &str = "node-2";

/// The present owner. It has left the cluster.
const PRESENT: &str = "node-3";

/// How long a test waits for something before it reports that it never happens. Far longer than any
/// of it takes on a loaded host.
const HANG_GUARD: Duration = Duration::from_secs(30);

fn by_tenant() -> ParametrizerName {
    named("by_tenant")
}

fn revision_of(scheduled: &ScheduledDomain) -> Arc<ExecutionRevision> {
    ExecutionRevision::from_scheduled(scheduled)
        .assured("the fixture schedules a complete revision")
}

/// The partition of `by_tenant` as the node [`HERE`] sees it, beside the node [`NEXT`].
struct ChangingHands {
    domain: DomainName,
    here: Runtime,
    /// The service of the present owner's partition on [`HERE`], which got no table yet.
    followed: TestBranchPartition,
    next: Runtime,
    /// How often [`NEXT`] was told that a branch is active.
    told: Arc<AtomicUsize>,
}

impl ChangingHands {
    async fn start() -> Self {
        let domain = domain("default");
        let (local, other) = (
            named::<ClusterNodeName>(HERE),
            named::<ClusterNodeName>(NEXT),
        );
        let authority = TestCertificateAuthority::generate();

        let next = Runtime::default();
        let told = Arc::new(AtomicUsize::new(0));
        let next_transport = authority.interconnect("test", &other).await;
        attach_loopback_cluster_over(&next, &other, next_transport.clone()).await;
        next_transport
            .register_handler::<BranchTablePageRequest, _, _>({
                let next = next.clone();
                move |_context, request| {
                    let next = next.clone();
                    async move {
                        let answer = next.answer_branch_table_page(&request);
                        BranchOwnershipResponse {
                            result: answer.map_err(BranchExchangeRefusal::Operation),
                        }
                    }
                }
            })
            .assured("the fixture registers each handler once");
        next_transport
            .register_handler::<BranchOwnershipRequest, _, _>({
                let next = next.clone();
                let told = told.clone();
                move |context, request| {
                    let next = next.clone();
                    let told = told.clone();
                    let peer = context.peer_node_id().clone();
                    async move {
                        told.fetch_add(1, Ordering::SeqCst);
                        let answer = next.answer_branch_ownership(&peer, request).await;
                        BranchOwnershipResponse {
                            result: answer.map_err(BranchExchangeRefusal::Operation),
                        }
                    }
                }
            })
            .assured("the fixture registers each handler once");

        let here = Runtime::default();
        let transport = authority.interconnect("test", &local).await;
        transport.register_outbound_target(
            other.clone(),
            NodeEndpoint::from(next_transport.local_addr()),
        );
        transport.replace_live_nodes(&BTreeSet::from([local.clone(), other]));
        attach_loopback_cluster_over(&here, &local, transport).await;
        install_unpaced_test_domain(&here, &domain);
        schedule_parametrizer(&here, &domain);
        let followed = here.install_test_branch_partition_without_table(
            &domain,
            &by_tenant(),
            Unit::SINGLE,
            named(PRESENT),
        );
        Self {
            domain,
            here,
            followed,
            next,
            told,
        }
    }

    /// Names what a swap to a schedule that gives the partition to `owner` makes of it.
    fn swap_to(&self, owner: &str) -> NamedPartitionSuccessions {
        let desired = revision_of(&scheduled_single_partition(&self.domain, owner));
        self.here.name_partition_successions(&self.domain, &desired)
    }

    /// The node [`NEXT`] already runs the schedule that makes it the partition's owner.
    fn next_keeps_the_list(&self) -> TestBranchPartition {
        self.next.install_test_owned_branch_partition(
            &self.domain,
            &by_tenant(),
            Unit::SINGLE,
            named(NEXT),
        )
    }

    /// What the node [`HERE`] decides about the branch of tenant `name`.
    async fn decided(&self, name: &str) -> Option<BranchBetweenOwners> {
        timeout(
            HANG_GUARD,
            self.here
                .branch_between_owners(&self.domain, &by_tenant(), &tenant(name)),
        )
        .await
        .expect("no question here waits for a node that is gone")
    }

    /// Tells the next owner of a record of tenant `name` that was accepted at `accepted_at`.
    async fn tell_next_owner(&self, name: &str, incarnation: u64, accepted_at: Timestamp) {
        timeout(
            HANG_GUARD,
            self.here.tell_next_partition_owner(
                &self.domain,
                &by_tenant(),
                &tenant(name),
                incarnation,
                BranchActivitySource::ProcessorInput,
                accepted_at,
            ),
        )
        .await
        .expect("nobody waits for a next owner that is gone");
    }
}

#[test]
fn a_swap_names_what_becomes_of_each_partition_until_it_ends() {
    let runtime = Runtime::default();
    let running = domain("default");
    let elsewhere = domain("elsewhere");
    let partition = |domain: &DomainName| {
        runtime.install_test_branch_partition_without_table(
            domain,
            &by_tenant(),
            Unit::SINGLE,
            named(PRESENT),
        )
    };
    let swapped = partition(&running);
    let untouched = partition(&elsewhere);

    let kept_by = |owner: &str| scheduled_single_partition(&running, owner);
    let next_epoch = ParametrizerPartitionEpoch::settled_change(
        None,
        ResolvedParametrizerPartitions::Direct(nonzero!(1u16)),
    );
    for (desired, succession) in [
        (kept_by(PRESENT), None),
        (kept_by(NEXT), Some(PartitionSuccession::Owner(named(NEXT)))),
        // The same owner keeps a list of its own for the next epoch.
        (
            kept_by(PRESENT).with_partition_epochs(BTreeMap::from([(by_tenant(), next_epoch)])),
            Some(PartitionSuccession::Ends),
        ),
        (
            ScheduledDomain::new(running.clone(), Vec::new(), Vec::new()),
            Some(PartitionSuccession::Ends),
        ),
    ] {
        let named = runtime.name_partition_successions(&running, &revision_of(&desired));
        assert_eq!(
            swapped.service.succession.load_full().as_deref(),
            succession.as_ref()
        );
        assert!(
            untouched.service.succession.load_full().is_none(),
            "a swap says nothing about the partitions of another domain"
        );
        drop(named);
        assert!(
            swapped.service.succession.load_full().is_none(),
            "a name ends with the swap that gave it"
        );
    }
}

/// This node has the complete list, and nobody keeps the next one yet: the other node has not made
/// the change, and this one would only do so once its swap goes on.
#[nervix_primitives::test]
async fn a_nodes_own_copy_of_the_list_decides_while_nobody_keeps_the_next_one() {
    let partition = ChangingHands::start().await;
    partition
        .followed
        .replace(1, [(tenant("acme"), 3), (tenant("moved"), 4)]);
    partition
        .followed
        .publish(2, [(tenant("moved"), 4, BranchDecisionKind::Drain)]);
    for next_owner in [NEXT, HERE] {
        let swap = partition.swap_to(next_owner);
        assert_eq!(
            partition.decided("acme").await,
            Some(BranchBetweenOwners::Held(3))
        );
        for ended in ["moved", "unheard-of"] {
            assert_eq!(
                partition.decided(ended).await,
                Some(BranchBetweenOwners::Ended)
            );
        }
        drop(swap);
    }
}

/// The next owner has made the change already. This node's copy of the list lacks the branch, or no
/// copy ever got here.
#[rstest::rstest]
#[nervix_primitives::test]
async fn the_next_owners_list_decides_about_a_branch_this_node_cannot_name(
    #[values(false, true)] holds_a_copy: bool,
) {
    let partition = ChangingHands::start().await;
    if holds_a_copy {
        partition.followed.replace(1, []);
    }
    let kept = partition.next_keeps_the_list();
    let incarnation = kept.place(&tenant("acme"), at(1)).await;
    let _swap = partition.swap_to(NEXT);
    assert_eq!(
        partition.decided("acme").await,
        Some(BranchBetweenOwners::Held(incarnation))
    );
    assert_eq!(
        partition.decided("unheard-of").await,
        Some(BranchBetweenOwners::Ended)
    );
}

#[nervix_primitives::test]
async fn a_node_that_can_read_no_list_does_not_know_the_branch() {
    let partition = ChangingHands::start().await;
    for next_owner in [NEXT, HERE] {
        let swap = partition.swap_to(next_owner);
        assert_eq!(
            partition.decided("acme").await,
            Some(BranchBetweenOwners::Unknown)
        );
        drop(swap);
    }
}

/// An owner that stays is only late with its answer, so nobody decides in its place.
#[nervix_primitives::test]
async fn a_node_decides_nothing_for_an_owner_that_stays() {
    let partition = ChangingHands::start().await;
    partition.followed.replace(1, [(tenant("acme"), 3)]);
    assert_eq!(partition.decided("acme").await, None);
    let staying = partition.swap_to(PRESENT);
    assert_eq!(partition.decided("acme").await, None);
    drop(staying);
    drop(partition.swap_to(NEXT));
    assert_eq!(
        partition.decided("acme").await,
        None,
        "the swap to the next owner is over"
    );
}

/// The next owner goes on with the idle lifetime of the branch, so it hears of a record its
/// predecessor never heard of. It is told once, also while it could not note the activity yet.
#[rstest::rstest]
#[nervix_primitives::test]
async fn the_next_owner_is_told_once_of_activity_its_predecessor_missed(
    #[values(false, true)] made_the_change: bool,
) {
    let partition = ChangingHands::start().await;
    let kept = if made_the_change {
        Some(partition.next_keeps_the_list())
    } else {
        None
    };
    let mut incarnation = 3;
    if let Some(kept) = &kept {
        incarnation = kept.place(&tenant("acme"), at(1)).await;
    }
    partition.tell_next_owner("acme", incarnation, at(5)).await;
    assert_eq!(
        partition.told.load(Ordering::SeqCst),
        0,
        "the partition has no next owner yet"
    );

    let _swap = partition.swap_to(NEXT);
    partition.tell_next_owner("acme", incarnation, at(7)).await;
    assert_eq!(partition.told.load(Ordering::SeqCst), 1);
    if let Some(kept) = &kept {
        let owner = kept.service.owner.lock().await;
        let owner = owner.as_ref().expect("the next owner keeps the partition");
        assert_eq!(
            owner.registry.last_activity_of(&tenant("acme")),
            Some(at(7))
        );
    }
}
