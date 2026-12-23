use meticulous::ResultExt as _;
use nervix_models::FieldName;

use super::*;
use crate::runtime_schema::RuntimeValue;

pub(super) fn tenant(name: &str) -> BranchKey {
    BranchKey::from_fields([(
        FieldName::parse("tenant").expect("valid test field"),
        RuntimeValue::String(name.to_owned()),
    )])
    .assured("one field forms a branch key")
}

pub(super) fn at(millis: i64) -> Timestamp {
    Timestamp::from_unix_nanos(millis * 1_000_000)
}

pub(super) fn subject() -> BranchPartitionSubject {
    BranchPartitionSubject {
        domain: DomainName::parse("default").expect("valid domain"),
        parametrizer: ParametrizerName::parse("tenants").expect("valid parametrizer"),
        unit: Unit::SINGLE,
        epoch: PartitionEpochNumber::FIRST,
    }
}

/// The clock of a domain that runs, reading `instant`.
pub(super) fn clock_at(instant: Timestamp) -> DomainClockLifecycle {
    let clock = DomainClockLifecycle::new(subject().domain);
    clock.install_held(instant);
    clock
}

/// The view of a follower of `view` after the owner's `publication` reached it.
fn after(view: &BranchTableView, publication: &BranchTablePublication) -> BranchTableView {
    let former = FormerViews::default();
    let clock = clock_at(at(0));
    let counts = ViewCounts {
        deciding: DecidingView(1),
        clock: &clock,
        former: &former,
    };
    view.apply(publication, &counts)
        .expect("the owner's next publication applies")
        .view
}

/// The view of a follower that heard the owner's `publications` from the first one on.
fn followed_after<'a>(
    publications: impl IntoIterator<Item = &'a BranchTablePublication>,
) -> BranchTableView {
    publications
        .into_iter()
        .fold(BranchTableView::default(), |view, publication| {
            after(&view, publication)
        })
}

#[test]
fn promoted_owner_replaces_a_followers_newer_but_obsolete_table() {
    let lost_owner = ClusterNodeName::parse("node-3").expect("valid node");
    let promoted_owner = ClusterNodeName::parse("node-2").expect("valid node");
    let follower = ParametrizerPartitionService::new(
        subject(),
        None,
        lost_owner.clone(),
        RelayPartitioning::Whole,
        1,
        clock_at(at(0)),
        ServiceOrigin::default(),
    );
    let former = FormerViews::default();
    assert!(
        follower.view.load().owner.is_none(),
        "an empty follower view cannot claim to be the owner's table"
    );
    let old = OwnersTable {
        owner: lost_owner,
        table: test_table(100, [(tenant("old"), 100)]),
    };
    follower.replace_view(old, &former);

    let recovered = OwnersTable {
        owner: promoted_owner.clone(),
        table: test_table(80, [(tenant("recovered"), 80)]),
    };
    // A follower may query the promoted owner before its first full publication arrives.
    follower.replace_view(recovered, &former);
    assert_eq!(follower.view.load().owner.as_ref(), Some(&promoted_owner));
    assert!(follower.view.load().entry(&tenant("old")).is_none());
    assert!(follower.view.load().entry(&tenant("recovered")).is_some());

    // A delayed query from that same owner must not roll back its newer publication.
    let delayed = OwnersTable {
        owner: promoted_owner,
        table: test_table(79, [(tenant("obsolete"), 79)]),
    };
    follower.replace_view(delayed, &former);
    assert!(follower.view.load().entry(&tenant("recovered")).is_some());
    assert!(follower.view.load().entry(&tenant("obsolete")).is_none());
}

#[test]
fn capacity_eviction_and_creation_are_one_partition_table_revision() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(2).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let c = tenant("C");
    let created_a = owner.place(a.clone(), at(1));
    let created_b = owner.place(b.clone(), at(2));
    owner.place(a.clone(), at(3));
    let created_c = owner.place(c.clone(), at(4));
    assert_eq!(owner.registry.len(), 2);
    assert!(owner.registry.contains_key(&a));
    assert!(!owner.registry.contains_key(&b));
    assert!(owner.registry.contains_key(&c));
    let publication = created_c.publication.expect("new key publishes a decision");
    assert_eq!(publication.changes.len(), 2);
    assert_eq!(publication.changes[0].kind, BranchDecisionKind::Remove);
    assert_eq!(publication.changes[1].kind, BranchDecisionKind::Create);

    let first = followed_after([
        &created_a.publication.expect("first creation"),
        &created_b.publication.expect("second creation"),
    ]);
    let after = after(&first, &publication);
    assert!(after.entry(&a).is_some());
    assert!(after.entry(&b).is_none());
    assert!(after.entry(&c).is_some());
    assert_eq!(after.version, publication.version);
    assert_eq!(
        super::tests::after(&after, &publication).version,
        publication.version,
        "a repeated publication changes nothing"
    );
}

#[test]
fn lowering_a_partition_share_removes_its_oldest_branches_without_another_record() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(3).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let c = tenant("C");
    let created = [
        owner.place(a.clone(), at(1)).publication.expect("A is new"),
        owner.place(b.clone(), at(2)).publication.expect("B is new"),
        owner.place(c.clone(), at(3)).publication.expect("C is new"),
    ];
    owner.limit = NonZeroUsize::new(1).expect("positive share");
    owner.limit_needs_trim = true;
    let removed = owner
        .trim_to_limit(None)
        .expect("the lower share removes two branches");
    assert_eq!(
        removed
            .changes
            .iter()
            .map(|change| change.key.clone())
            .collect::<Vec<_>>(),
        vec![
            BranchKey::to_remote_key(&Some(a.clone())),
            BranchKey::to_remote_key(&Some(b.clone())),
        ]
    );
    assert_eq!(owner.registry.len(), 1);
    assert!(owner.registry.contains_key(&c));
    let after = after(&followed_after(&created), &removed);
    assert!(after.entry(&a).is_none());
    assert!(after.entry(&b).is_none());
    assert!(after.entry(&c).is_some());
}

#[test]
fn a_record_at_a_lowered_share_keeps_its_branch_and_removes_older_branches() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(3).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let c = tenant("C");
    owner.place(a.clone(), at(1));
    owner.place(b.clone(), at(2));
    owner.place(c.clone(), at(3));
    owner.limit = NonZeroUsize::new(1).expect("positive share");
    owner.limit_needs_trim = true;
    let kept = owner.place(a.clone(), at(4));
    let changes = kept.publication.expect("the older branches are removed");
    assert_eq!(changes.changes.len(), 2);
    assert!(
        changes
            .changes
            .iter()
            .all(|change| change.kind == BranchDecisionKind::Remove)
    );
    assert_eq!(owner.registry.len(), 1);
    assert!(owner.registry.contains_key(&a));
    assert!(!owner.registry.contains_key(&b));
    assert!(!owner.registry.contains_key(&c));
}

#[test]
fn equal_timestamp_activity_still_moves_a_branch_to_the_back_of_lru() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(2).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let a = tenant("A");
    let b = tenant("B");
    owner.place(a.clone(), at(1));
    let b_incarnation = owner.place(b.clone(), at(1)).incarnation;
    owner.place(a.clone(), at(1));
    owner.place(tenant("C"), at(1));
    assert!(owner.registry.contains_key(&a));
    assert!(!owner.registry.contains_key(&b));

    owner.place(b.clone(), at(2));
    assert!(!owner.report(&b, b_incarnation, at(3)).0);
    assert_eq!(owner.registry.last_activity_of(&b), Some(at(2)));
}

#[test]
fn an_inherited_key_keeps_its_lifetime_when_its_external_shard_changes() {
    use nervix_models::{ExternalPartition, InheritedPartitionOrigin};

    let origin = |partition, epoch| InheritedPartitionOrigin {
        partition: ExternalPartition::new(partition),
        epoch: PartitionEpochNumber::new(std::num::NonZeroU64::new(epoch).expect("positive epoch")),
        unit: Unit::SINGLE,
    };
    let key = |partition, epoch| {
        BranchKey::from_inherited_fields(
            [(
                FieldName::parse("tenant").expect("valid field"),
                RuntimeValue::String("alpha".to_owned()),
            )],
            origin(partition, epoch),
        )
        .expect("valid inherited key")
    };
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(2).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let old = key(7, 1);
    let new = key(13, 2);
    let created = owner.place(old, at(1));
    let (reported, publication) = owner.report(&new, created.incarnation, at(2));
    assert!(reported);
    assert_eq!(owner.registry.len(), 1);
    assert_eq!(
        owner
            .registry
            .stored_key(&new)
            .and_then(BranchKey::inherited_origin),
        new.inherited_origin(),
    );
    let publication = publication.expect("the new origin reaches followers");
    assert_eq!(publication.changes[0].kind, BranchDecisionKind::Keep);
    let follower = followed_after([
        &created.publication.expect("creation was published"),
        &publication,
    ]);
    assert_eq!(
        follower
            .decided()
            .map(|(key, _)| key.inherited_origin())
            .collect::<Vec<_>>(),
        [new.inherited_origin()],
    );
}

#[test]
fn a_delayed_older_report_does_not_change_lru_order() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(2).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let a_incarnation = owner.place(a.clone(), at(1)).incarnation;
    owner.place(b.clone(), at(2));
    assert!(owner.report(&a, a_incarnation, at(0)).0);
    owner.place(tenant("C"), at(3));
    assert!(!owner.registry.contains_key(&a));
    assert!(owner.registry.contains_key(&b));
}

#[test]
fn a_released_key_is_not_drained_before_the_claimant_forgets_it() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(2).expect("positive limit"),
        std::time::Duration::from_millis(5),
        Vec::new(),
        BranchRegistry::new(),
    );
    let a = tenant("A");
    let created = owner.place(a.clone(), at(1));
    let incarnation = created.incarnation;
    let (outcome, released) = owner.release(&a);
    assert!(matches!(
        outcome,
        PartitionClaimOutcome::Released(ReleasedKey::Branch(_))
    ));
    let released = released.expect("the first release is published");
    assert_eq!(released.changes[0].kind, BranchDecisionKind::Release);
    assert!(
        owner.release(&a).1.is_none(),
        "retry must keep the same lifetime"
    );
    assert_eq!(owner.registry.incarnation_of(&a), Some(incarnation));
    let removed = owner.forget(&a).expect("forget publishes removal");
    assert_eq!(removed.changes[0].kind, BranchDecisionKind::Remove);
    assert!(owner.forget(&a).is_none(), "forget is idempotent");
    let after = followed_after([
        &created.publication.expect("creation was published"),
        &released,
        &removed,
    ]);
    assert!(after.entry(&a).is_none());
}

/// A generator makes output without input, so it hears at once that its branch drains. Everything
/// else keeps what it holds until the branch goes, so an expired branch wakes it once and not twice.
#[test]
fn a_draining_branch_wakes_only_what_makes_output_by_itself() {
    let partition = TestBranchPartition {
        service: ParametrizerPartitionService::new(
            subject(),
            None,
            ClusterNodeName::parse("node-1").expect("valid node"),
            RelayPartitioning::Whole,
            1,
            clock_at(at(0)),
            ServiceOrigin::default(),
        ),
    };
    let (acme, beta) = (tenant("acme"), tenant("beta"));
    partition.replace(1, [(acme.clone(), 1), (beta.clone(), 2)]);
    let mut followers = partition.service.changes();
    let mut generators = partition.service.drains();
    // Whether one decision wakes whoever follows the table, and whether it wakes the generators.
    let mut woken_by = |version, key: &BranchKey, incarnation, kind| {
        partition.publish(version, [(key.clone(), incarnation, kind)]);
        [&mut followers, &mut generators].map(|signal| {
            let woken = signal
                .has_changed()
                .expect("the partition's service keeps its signals");
            signal.mark_unchanged();
            woken
        })
    };
    assert_eq!(
        woken_by(2, &acme, 1, BranchDecisionKind::Drain),
        [false, true]
    );
    assert_eq!(
        woken_by(3, &acme, 1, BranchDecisionKind::Remove),
        [true, false]
    );
    assert_eq!(
        woken_by(4, &beta, 2, BranchDecisionKind::Release),
        [true, false]
    );
    assert_eq!(
        woken_by(5, &tenant("gamma"), 3, BranchDecisionKind::Create),
        [false, false]
    );
}

#[test]
fn a_claimed_branch_keeps_its_incarnation_and_evicts_only_this_partitions_lru() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(2).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let c = tenant("C");
    owner.place(a.clone(), at(1));
    owner.place(b.clone(), at(2));
    let publication = owner.admit_claimed(c.clone(), at(3), 100, Unit::SINGLE);
    assert_eq!(publication.changes[0].kind, BranchDecisionKind::Remove);
    assert_eq!(publication.changes[1].kind, BranchDecisionKind::Create);
    assert!(!owner.registry.contains_key(&a));
    assert!(owner.registry.contains_key(&b));
    assert_eq!(owner.registry.incarnation_of(&c), Some(100));
    assert_eq!(
        owner
            .table
            .branches
            .get(&c)
            .and_then(|entry| entry.pending_forget),
        Some(Unit::SINGLE)
    );
}

/// While the partition count changes, a key's branch counts as held while any published view
/// of the current or the previous count holds it, as removed once every such view is known and
/// none does, and as unknown while one of those views is missing.
#[test]
fn a_moving_key_is_held_while_any_view_of_either_partition_count_holds_it() {
    let runtime = Runtime::default();
    let subject = subject();
    let owner = ClusterNodeName::parse("node-1").expect("valid owner");
    let partitioning = |count| {
        RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).expect("a positive partition count"),
        ))
    };
    // Growing from two partitions to three: the views of units 0, 1 and 2 decide.
    let transition = UnitPartitionTransition {
        parametrizer: subject.parametrizer.clone(),
        epoch: subject.epoch,
        current: partitioning(3),
        previous: partitioning(2),
        unit: Unit::partition(2),
    };
    let holds = |key: &BranchKey| {
        runtime.branch_partition_views_hold_key(
            &subject.domain,
            &subject.parametrizer,
            &transition,
            key,
        )
    };
    let holds_incarnation = |key: &BranchKey, incarnation| {
        runtime.branch_partition_views_hold_incarnation(
            &subject.domain,
            &subject.parametrizer,
            &transition,
            key,
            incarnation,
        )
    };
    let install = |unit, branches: Vec<(BranchKey, u64)>| {
        runtime.install_test_branch_partition(
            &subject.domain,
            &subject.parametrizer,
            unit,
            owner.clone(),
            branches,
        )
    };
    let first = install(Unit::partition(0), vec![(tenant("acme"), 1)]);
    let _second = install(Unit::partition(1), vec![(tenant("beta"), 2)]);
    assert_eq!(
        holds(&tenant("acme")),
        Some(true),
        "one view holding the key is enough"
    );
    assert_eq!(
        holds(&tenant("gamma")),
        None,
        "while a view is missing, a key no known view holds may still be held"
    );

    let _third = install(Unit::partition(2), Vec::new());
    assert_eq!(holds(&tenant("gamma")), Some(false));
    first.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        holds(&tenant("acme")),
        Some(false),
        "a removed key is held by no view of either count"
    );
    assert_eq!(holds_incarnation(&tenant("beta"), 2), Some(true));
    assert_eq!(
        holds_incarnation(&tenant("beta"), 1),
        Some(false),
        "a view holding another incarnation does not hold this one"
    );
}
