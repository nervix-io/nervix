//! Which owners count as lost, and how the steps of a claim end that wait for one.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Tests of when an owner is lost, and of the claim steps that end with it: a request
//!   to that owner, a wait for what its unit publishes, and the read of its partition's table.
//! - **Depends on.** The claimant's node in a loopback cluster whose live members the tests choose,
//!   and an installed revision that places the holder on another node.
//! - **Must not know.** What a unit does with the input of a step that ended, or how the
//!   application layer judges which nodes can take work.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{num::NonZeroU16, time::Duration};

use error_stack::Report;
use futures_util::FutureExt as _;
use meticulous::OptionExt as _;
use nervix_interconnect::{
    PartitionClaimSubject, RemoteOperationFailure, RemoteOperationSubject, RetryEnd, Transport,
};
use nervix_models::{
    DomainName, ModelKind, ModelName, NodeRef, ParametrizerPartitionEpoch,
    ResolvedParametrizerPartitions, Unit,
};
use nervix_primitives::{sync::CancellationToken, time::timeout};

use super::*;
use crate::runtime::{
    DomainRoutingSnapshot, DomainsElsewhere, RelayPartitioning,
    parametrizer_partition::copy_home::HeldCopy,
    partition_claims::{PartitionClaimError, UnitPartitionTransition},
    test_fixtures::{
        attach_loopback_cluster, domain, inherited_tenant_key, install_test_domain_revision,
        install_unpaced_test_domain, leave_test_units_unowned, named, place_test_units,
        test_execution_revision,
    },
};

/// The unit that asks for a key.
const CLAIMANT: Unit = Unit::partition(5);

/// The unit that may have the key.
const HOLDER: Unit = Unit::partition(1);

/// How long a test waits for something that is due at once.
const AT_ONCE: Duration = Duration::from_secs(30);

/// The node of the claimant, whose runtime the tests drive.
fn this_node() -> ClusterNodeName {
    named("node-1")
}

/// The node of the holder.
fn owner() -> ClusterNodeName {
    named("node-2")
}

/// The claimant's node. It is a live member beside the owner of the holder until a test says that
/// the owner left.
struct ClaimantsNode {
    runtime: Runtime,
    transport: Transport,
    domain: DomainName,
    entity: NodeRef,
}

impl ClaimantsNode {
    async fn start() -> Self {
        let runtime = Runtime::default();
        attach_loopback_cluster(&runtime, &this_node()).await;
        let transport = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .assured("joining the loopback cluster attached the dispatcher")
            .interconnect
            .clone();
        let domain = domain("claims");
        install_unpaced_test_domain(&runtime, &domain);
        let entity = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("distinct"));
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(&mut revision, &entity, [HOLDER], &owner());
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        let node = Self {
            runtime,
            transport,
            domain,
            entity,
        };
        node.owner_returns();
        node
    }

    /// Membership no longer lists the owner, as after its process ended.
    fn owner_leaves(&self) {
        self.transport
            .replace_live_nodes(&BTreeSet::from([this_node()]));
    }

    fn owner_returns(&self) {
        self.transport
            .replace_live_nodes(&BTreeSet::from([this_node(), owner()]));
    }

    /// Installs a revision of a leader that found no node for the holder's unit, as after its owner
    /// left while no other node could take units over.
    fn leave_holder_unowned(&self) {
        let mut revision = test_execution_revision(&self.domain, Vec::new());
        leave_test_units_unowned(&mut revision, &self.entity, [HOLDER]);
        install_test_domain_revision(
            &self.runtime,
            &self.domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
    }

    /// Takes a claim step whose every attempt fails with what `failure` builds, and returns how the
    /// step ends once this node saves what it holds while no other one takes units over.
    async fn step_that_fails_with(
        &self,
        failure: impl Fn() -> Report<PartitionClaimError>,
    ) -> Report<PartitionClaimError> {
        let ended = CancellationToken::new();
        let mut step = std::pin::pin!(self.runtime.until_partition_step(
            &self.domain,
            &self.entity,
            &ended,
            || std::future::ready(Err::<(), _>(failure())),
        ));
        assert!(step.as_mut().now_or_never().is_none());
        self.owner_leaves();
        assert!(step.as_mut().now_or_never().is_none());
        self.runtime.mark_node_saving(DomainsElsewhere::Every);
        assert!(
            step.as_mut().now_or_never().is_none(),
            "the unit can still get another owner"
        );

        self.runtime.mark_node_saving(DomainsElsewhere::NONE);
        let step = timeout(AT_ONCE, step)
            .await
            .expect("no step waits for a node that no other one replaces");
        let Err(error) = step.assured("the moves of the step's unit go on") else {
            panic!("every attempt of the step fails");
        };
        error
    }
}

/// An owner that left can return, or its units get another owner. It is lost only while neither can
/// happen before this node ends.
#[nervix_primitives::test]
async fn an_owner_is_lost_once_it_left_while_no_other_node_takes_its_units() {
    let node = ClaimantsNode::start().await;
    let is_lost = || node.runtime.owner_is_lost(&owner());
    node.owner_leaves();
    assert!(!is_lost(), "a node that serves waits for the owner");
    node.runtime.mark_node_saving(DomainsElsewhere::Every);
    assert!(!is_lost(), "another node can take the owner's units over");

    let runs_on_a_cordoned_node = BTreeSet::from([node.domain.clone()]);
    for elsewhere in [
        DomainsElsewhere::Only(runs_on_a_cordoned_node),
        DomainsElsewhere::NONE,
    ] {
        node.runtime.mark_node_saving(elsewhere);
        assert!(is_lost());
        assert!(
            !node.runtime.owner_is_lost(&this_node()),
            "this node runs its own units until its save ended"
        );
    }

    node.owner_returns();
    assert!(!is_lost(), "an owner that is back answers again");
}

/// The owner can leave before or after this node learns that no other one takes units over.
#[nervix_primitives::test]
async fn a_wait_ends_with_a_lost_owner_whichever_of_the_two_comes_last() {
    let node = ClaimantsNode::start().await;
    let owners = || AwaitedOwners::from_iter([Some(this_node()), Some(owner())]);
    let mut lost = std::pin::pin!(node.runtime.until_owner_is_lost(owners));
    assert!(lost.as_mut().now_or_never().is_none());
    node.owner_leaves();
    assert!(lost.as_mut().now_or_never().is_none());
    node.runtime.mark_node_saving(DomainsElsewhere::NONE);
    timeout(AT_ONCE, lost)
        .await
        .expect("the owner had left when the last node that could replace it stopped");

    node.owner_returns();
    let mut lost = std::pin::pin!(node.runtime.until_owner_is_lost(owners));
    assert!(lost.as_mut().now_or_never().is_none());
    node.owner_leaves();
    timeout(AT_ONCE, lost)
        .await
        .expect("no node could replace the owner when it left");

    let only_this_node = || AwaitedOwners::from_iter([Some(this_node())]);
    assert!(
        node.runtime
            .until_owner_is_lost(only_this_node)
            .now_or_never()
            .is_none(),
        "a node never loses itself"
    );
}

/// The plan that follows a departure names no owner for a unit that no other node could take. The
/// next plan can still name one, until every node stops.
#[nervix_primitives::test]
async fn a_wait_ends_for_a_unit_that_no_node_owns_once_none_can_take_it() {
    let node = ClaimantsNode::start().await;
    let owners = || AwaitedOwners::from_iter([Some(owner()), None]);
    let mut lost = std::pin::pin!(node.runtime.until_owner_is_lost(owners));
    assert!(lost.as_mut().now_or_never().is_none());
    node.runtime.mark_node_saving(DomainsElsewhere::Every);
    assert!(
        lost.as_mut().now_or_never().is_none(),
        "another node can still take the unit"
    );

    node.runtime.mark_node_saving(DomainsElsewhere::NONE);
    timeout(AT_ONCE, lost)
        .await
        .expect("nobody gives the unit an owner any more");
}

/// A step waits for the return of the owner it asked, or for its unit's next owner. While every
/// node stops, neither comes.
#[nervix_primitives::test]
async fn a_claim_step_ends_once_the_owner_it_asked_is_lost() {
    let node = ClaimantsNode::start().await;
    let entity = node.entity.clone();
    let error = node
        .step_that_fails_with(|| {
            Report::new(PartitionClaimError::Request {
                entity: entity.clone(),
                unit: HOLDER,
            })
            .attach_printable(RetryEnd::MemberLeft)
        })
        .await;
    assert!(error.current_context().is_a_lost_owner(), "{error:#}");
}

/// The plan can also leave the holder's unit without an owner before the step asks it. The step then
/// has nobody to ask, and waits for the plan that places the unit.
#[nervix_primitives::test]
async fn a_claim_step_ends_once_no_node_can_take_the_unit_it_needs() {
    let node = ClaimantsNode::start().await;
    node.leave_holder_unowned();
    let error = node
        .step_that_fails_with(|| {
            node.runtime
                .partition_unit_owner(&node.domain, &node.entity, HOLDER)
                .expect_err("no node owns the holder's unit")
        })
        .await;
    assert!(error.current_context().is_a_lost_owner(), "{error:#}");
}

/// A holder that cannot answer yet says so, and the step waits for what the holder publishes next.
/// Its node can leave before it published anything.
#[nervix_primitives::test]
async fn a_claim_step_ends_once_the_owner_of_the_holder_it_waits_for_is_lost() {
    let node = ClaimantsNode::start().await;
    let entity = node.entity.clone();
    let domain = node.domain.clone();
    let error = node
        .step_that_fails_with(|| {
            Report::new(PartitionClaimError::Refused {
                entity: entity.clone(),
                unit: HOLDER,
                failure: RemoteOperationFailure::not_ready(RemoteOperationSubject::entity(
                    &domain,
                    ModelKind::Deduplicator,
                    entity.identifier.clone(),
                )),
            })
        })
        .await;
    assert!(error.current_context().is_a_lost_owner(), "{error:#}");
}

/// A claimant reads the table of the holder's partition before it takes a released copy, unless its
/// own table says that the copy goes on here. With the table's owner lost, nobody can say that the
/// holder's partition does not keep the copy, so the claim ends and the copy stays where it is.
#[nervix_primitives::test]
async fn a_released_copy_is_not_taken_once_the_table_that_may_keep_it_is_lost() {
    const MOVED: u64 = 4;
    let node = ClaimantsNode::start().await;
    let inherited = |count: u16| {
        ResolvedParametrizerPartitions::Inherited(
            NonZeroU16::new(count).assured("the test uses positive partition counts"),
        )
    };
    let grown = ParametrizerPartitionEpoch::changed(None, inherited(4), inherited(8));
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: grown.number,
        current: RelayPartitioning::of_partitions(inherited(8)),
        previous: RelayPartitioning::of_partitions(inherited(4)),
        unit: CLAIMANT,
    };
    let install_partition = |unit: Unit, owner: ClusterNodeName| {
        node.runtime.install_test_branch_partition_of_epoch(
            &node.domain,
            &transition.parametrizer,
            unit,
            transition.epoch,
            owner,
        )
    };
    let claimants = install_partition(CLAIMANT, this_node());
    let _holders = install_partition(HOLDER, owner());
    claimants.replace(1, []);

    let subject = PartitionClaimSubject {
        domain: node.domain.clone(),
        entity: node.entity.clone(),
        epoch: transition.epoch,
        holder: HOLDER,
        claimant: CLAIMANT,
    };
    let beta = inherited_tenant_key("beta", 5, transition.epoch);
    let stays = || {
        node.runtime
            .released_copy_stays(&subject, &transition, &beta, HeldCopy::Branch(MOVED))
    };
    node.owner_leaves();
    let Err(unread) = stays().await else {
        panic!("the owner of the holder's table is away");
    };
    assert!(
        matches!(
            unread.current_context(),
            PartitionClaimError::HolderTable { unit: HOLDER, .. }
        ),
        "the partition's next owner answers, so the step is taken again: {unread:#}"
    );

    node.runtime.mark_node_saving(DomainsElsewhere::NONE);
    let Err(lost) = stays().await else {
        panic!("nobody can say whether the holder's partition keeps the copy");
    };
    assert!(lost.current_context().is_a_lost_owner(), "{lost:#}");

    claimants.replace(2, [(beta.clone(), MOVED)]);
    let stays = stays()
        .await
        .expect("the claimant's own table says that the copy goes on here");
    assert!(!stays);
}
