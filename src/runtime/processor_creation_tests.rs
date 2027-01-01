//! The parts a processor unit instantiates for the branches its partition creates.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of which created branches get the unit's part, of the input that waited
//!   for one, and of what a pass reports to the unit's loop.
//! - **Depends on.** The production pass, the partition's published view and the runtime's test
//!   fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::BranchDecisionKind;
use nervix_models::{PartitionEpochNumber, ResolvedParametrizerPartitions};

use super::*;
use crate::runtime::{
    parametrizer_partition::TestBranchPartition,
    partition_claims::UnitPartitionTransition,
    test_fixtures::{processor_feed::ProcessorFeed, source_answer, valued_batch},
};

/// A junction unit of a parametrized graph, whose partition an owner on this node publishes. Its
/// branches run what waits for them without asking that owner.
struct CreatingUnit {
    context: ProcessorRuntimeContext,
    template: Arc<BranchTemplate>,
    partition: TestBranchPartition,
    parts: ProcessorParts,
    orders: ProcessorFeed,
    relays: Arc<UnitRelays>,
}

impl CreatingUnit {
    fn new(
        transition: Option<UnitPartitionTransition>,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let parametrizer = named::<ParametrizerName>("by_tenant");
        let mut template = junction_branch_template("route_orders", "orders");
        template.parametrizer = Some(parametrizer.clone());
        template.partition_transition = transition;
        let partition = runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            template.owner.unit,
            named("node-1"),
            branches,
        );
        let parts = ProcessorParts::new(&runtime, &domain, &template);
        let orders = ProcessorFeed::of_tenants(&runtime, &domain, &template.root_relay, 1);
        let relays = UnitRelays::asking_nobody(
            vec![orders.input(&template.owner)],
            runtime.unit_quiesce_counters(&domain, template.owner.clone()),
        );
        Self {
            context: ProcessorRuntimeContext::new(runtime, domain),
            template: Arc::new(template),
            partition,
            parts,
            orders,
            relays: Arc::new(relays),
        }
    }

    /// Follows what the partition decided since the last pass, as the unit's loop does.
    async fn follow(&mut self) -> Option<Followed> {
        let decisions = self.parts.take_decisions()?;
        Some(self.instantiate(decisions).await)
    }

    /// Runs one pass over `decisions`, beside the unit's loop.
    async fn instantiate(&self, decisions: FollowedDecisions) -> Followed {
        decisions
            .instantiate(
                self.context.clone(),
                Arc::clone(&self.template),
                Arc::clone(&self.relays),
                Timestamp::from_unix_nanos(1_000),
            )
            .await
    }

    fn lifetime_of(&self, key: &BranchKey) -> Option<u64> {
        self.parts.incarnation_of(&Some(key.clone()))
    }
}

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("a test key has one field")
}

/// Every branch the partition holds gets the unit's part without any input, in the lifetime the
/// partition decided. A pass that only met creations asks for no check of the parts the unit
/// holds, and one with nothing new visits nothing.
#[nervix_primitives::test]
async fn a_created_branch_gets_its_part_before_any_input() {
    let (acme, globex) = (tenant("acme"), tenant("globex"));
    let mut unit = CreatingUnit::new(None, [(acme.clone(), 3)]);
    let created = |latest| Followed {
        created: Some(latest),
        ended: false,
    };
    assert_eq!(unit.follow().await, Some(created(3)));
    assert_eq!(unit.lifetime_of(&acme), Some(3));
    assert_eq!(unit.follow().await, None, "nothing was decided since");

    unit.partition
        .publish(2, [(globex.clone(), 4, BranchDecisionKind::Create)]);
    assert_eq!(unit.follow().await, Some(created(4)));
    assert_eq!(unit.lifetime_of(&globex), Some(4));
    assert_eq!(
        unit.lifetime_of(&acme),
        Some(3),
        "a sibling's creation changes nothing else"
    );
}

/// A batch can reach the unit before the pass that builds its branch's part. It waits with the unit
/// until the new part takes it over, and so does the batch that comes behind it.
#[nervix_primitives::test]
async fn a_created_branch_runs_the_input_that_came_before_its_part() {
    let acme = tenant("acme");
    let mut unit = CreatingUnit::new(None, [(acme.clone(), 3)]);
    let (acks, waited) = AckSet::root();
    unit.orders
        .publish(valued_batch(Some(acme.clone()), 1, acks))
        .await;
    assert_eq!(unit.orders.unread(), 1, "no part of the branch is here yet");

    unit.follow().await.assured("a branch was created");
    assert_eq!(source_answer(waited).await, AckOutcome::Ack);
    let (acks, next) = AckSet::root();
    unit.orders
        .publish(valued_batch(Some(acme.clone()), 2, acks))
        .await;
    assert_eq!(source_answer(next).await, AckOutcome::Ack);
    assert_eq!(unit.orders.unread(), 0);
}

/// The revision of the unit's lifecycle covers every lifetime it names. A handoff restores a branch
/// only under a revision that does, and a partition's lifetimes run ahead of a new unit's revision.
#[nervix_primitives::test]
async fn a_created_branchs_lifetime_is_covered_by_the_units_revision() {
    let acme = tenant("acme");
    let mut unit = CreatingUnit::new(None, [(acme.clone(), 41)]);
    assert!(unit.parts.version() < 41, "the unit has just begun");
    let followed = unit.follow().await.assured("a branch was created");
    let latest = followed.created.assured("the pass installed a part");
    unit.parts.branches_appeared(latest);

    let entries = unit.parts.snapshot_entries();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].incarnation, 41);
    assert!(unit.parts.version() > entries[0].incarnation);
}

/// The unit offers its lifecycle to its replicas when branch lifetimes entered it. A created branch
/// and a part installed in a lifetime the unit did not hold change its appearances; activity, a
/// part put back in the lifetime the unit holds and a removal leave them as they are.
#[nervix_primitives::test]
async fn only_a_lifetime_that_enters_the_unit_changes_its_appearances() {
    let (acme, globex) = (tenant("acme"), tenant("globex"));
    let mut unit = CreatingUnit::new(None, [(acme.clone(), 3)]);
    let begun = unit.parts.appearances();
    let followed = unit.follow().await.assured("a branch was created");
    unit.parts
        .branches_appeared(followed.created.assured("the pass installed a part"));
    let created = unit.parts.appearances();
    assert_ne!(created, begun, "a created branch entered the unit");

    let at = Timestamp::from_unix_nanos(2_000);
    let acme = Some(acme);
    unit.parts.touch(&acme, at);
    let activity = unit
        .parts
        .activity(&acme)
        .assured("the unit holds the created branch");
    assert_eq!(activity.latest().at, at);
    assert_eq!(
        unit.parts.appearances(),
        created,
        "activity begins no lifetime"
    );

    let globex = Some(globex);
    unit.parts
        .install(
            &globex,
            5,
            at,
            ProcessorBranchSlot::Changing { claimed_copy: None },
        )
        .assured("a parametrized unit holds a part of any key of its partition");
    let installed = unit.parts.appearances();
    assert_ne!(installed, created, "a key the unit did not hold entered it");

    unit.parts
        .install(
            &globex,
            5,
            at,
            ProcessorBranchSlot::Changing { claimed_copy: None },
        )
        .assured("a parametrized unit holds a part of any key of its partition");
    assert_eq!(
        unit.parts.appearances(),
        installed,
        "a part put back in the lifetime the unit holds begins none"
    );

    drop(unit.parts.remove(&globex));
    assert_eq!(unit.parts.appearances(), installed, "a removal begins none");
}

/// A removal creates nothing and tells the loop to check the parts it holds; the part stays until
/// the loop has stopped it. A lifetime that begins meanwhile waits for that stop.
#[nervix_primitives::test]
async fn a_returning_key_gets_its_new_part_once_the_old_one_has_ended() {
    let acme = tenant("acme");
    let branch = Some(acme.clone());
    let mut unit = CreatingUnit::new(None, [(acme.clone(), 3)]);
    unit.follow().await.assured("the first branch was created");

    unit.partition
        .publish(2, [(acme.clone(), 3, BranchDecisionKind::Remove)]);
    let ended = Followed {
        created: None,
        ended: true,
    };
    assert_eq!(unit.follow().await, Some(ended));
    assert_eq!(unit.lifetime_of(&acme), Some(3), "the loop stops the part");

    unit.partition
        .publish(3, [(acme.clone(), 7, BranchDecisionKind::Create)]);
    assert_eq!(unit.follow().await, Some(ended));
    assert_eq!(
        unit.lifetime_of(&acme),
        Some(3),
        "the new lifetime waits for the old part to end"
    );

    drop(unit.parts.remove(&branch));
    unit.parts.follow_again(&branch);
    let followed = unit.follow().await.assured("the key is visited again");
    assert_eq!(followed.created, Some(7));
    assert_eq!(unit.lifetime_of(&acme), Some(7));
}

/// The partition can remove a branch while a pass builds its part. The part is then in no entry of
/// the view, and the next pass ends it, so nothing of the branch stays listed or running.
#[nervix_primitives::test]
async fn a_branch_removed_while_its_part_is_built_leaves_no_part() {
    let acme = tenant("acme");
    let mut unit = CreatingUnit::new(None, [(acme.clone(), 3)]);
    let decisions = unit.parts.take_decisions().assured("a branch was created");
    let built_in = decisions.view.parts(&acme).assured("the view names acme");
    unit.partition
        .publish(2, [(acme.clone(), 3, BranchDecisionKind::Remove)]);
    unit.instantiate(decisions).await;
    assert!(!built_in.is_empty(), "the pass built the part it began");
    assert_eq!(unit.lifetime_of(&acme), None, "the view lost the branch");

    let followed = unit.follow().await.assured("the removal was decided");

    assert!(followed.ended);
    assert!(built_in.is_empty(), "the part ended with its branch");
}

/// While the partition count changes, a key whose state may lie in another unit gets no empty part,
/// since its claim brings that state; a key this unit already served gets its part.
#[nervix_primitives::test]
async fn a_key_whose_state_may_lie_in_another_unit_is_left_to_its_claim() {
    let partitions = |count: u16| {
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).assured("the test counts are positive"),
        ))
    };
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: PartitionEpochNumber::FIRST.next(),
        current: partitions(2),
        previous: partitions(4),
        holding: std::collections::BTreeSet::new(),
        unit: Unit::partition(0),
    };
    let mut served = None;
    let mut elsewhere = None;
    for number in 0..64 {
        let key = tenant(&format!("tenant-{number}"));
        if transition.misplaces(&Some(key.clone())) {
            continue;
        }
        if transition.may_lie_elsewhere(&Some(key.clone())) {
            elsewhere = Some(key);
        } else {
            served = Some(key);
        }
    }
    let served = served.assured("one of 64 keys stays on partition 0");
    let elsewhere = elsewhere.assured("one of 64 keys moves from partition 2 to partition 0");
    let mut unit = CreatingUnit::new(
        Some(transition),
        [(served.clone(), 1), (elsewhere.clone(), 2)],
    );
    unit.follow().await.assured("two branches were created");
    assert_eq!(unit.lifetime_of(&served), Some(1));
    assert_eq!(unit.lifetime_of(&elsewhere), None);
}

/// A holding unit never builds a fresh empty part for a key the new partition count moved to
/// another unit, and a pass skips any key whose part a concurrent first batch is already building.
#[nervix_primitives::test]
async fn misplaced_keys_and_in_progress_builds_are_skipped_by_creation_pass() {
    let partitions = |count: u16| {
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).assured("the test counts are positive"),
        ))
    };
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: PartitionEpochNumber::FIRST.next(),
        current: partitions(4),
        previous: partitions(2),
        holding: std::collections::BTreeSet::new(),
        unit: Unit::partition(0),
    };
    let mut kept = None;
    let mut misplaced = None;
    for number in 0..64 {
        let key = tenant(&format!("tenant-{number}"));
        if transition.may_lie_elsewhere(&Some(key.clone())) {
            continue;
        }
        if transition.misplaces(&Some(key.clone())) {
            misplaced = Some(key);
        } else {
            kept = Some(key);
        }
    }
    let kept = kept.assured("one of 64 keys stays on partition 0");
    let misplaced = misplaced.assured("one of 64 keys moves from partition 0 to partition 2");
    let mut unit = CreatingUnit::new(
        Some(transition),
        [(kept.clone(), 1), (misplaced.clone(), 2)],
    );
    // Reserve `kept` as if a first batch is concurrently building it.
    let processor_parts = unit.parts.begin_building(&Some(kept.clone()), 1);
    let crate::runtime::processor_parts::BeginProcessorBuild::Claimed(guard) = processor_parts
    else {
        panic!("expected exclusive build reservation for kept key");
    };

    let followed = unit.follow().await.assured("two branches were created");
    assert_eq!(followed.created, None);
    assert_eq!(
        unit.lifetime_of(&kept),
        None,
        "creation pass must not race with an in-progress first-batch build"
    );
    assert_eq!(
        unit.lifetime_of(&misplaced),
        None,
        "holding unit must not create fresh empty parts for misplaced keys"
    );

    drop(guard);
    unit.parts.follow_again(&Some(kept.clone()));
    let followed = unit.follow().await.assured("kept key is revisited");
    assert_eq!(followed.created, Some(1));
    assert_eq!(unit.lifetime_of(&kept), Some(1));
}
