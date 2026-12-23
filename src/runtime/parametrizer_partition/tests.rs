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
        None,
    );
    assert!(
        follower.view.load().owner.is_none(),
        "an empty follower view cannot claim to be the owner's table"
    );
    let entry = |key: BranchKey, incarnation| BranchTableEntryWire {
        key: BranchKey::to_remote_key(&Some(key)),
        incarnation,
        draining: false,
        wasm: nervix_models::BranchWasmStates::none(),
    };
    let old = BranchTableView::replace_from_wire(lost_owner, 100, vec![entry(tenant("old"), 100)])
        .expect("valid old owner's table");
    follower.replace_view(old);

    let recovered = BranchTableView::replace_from_wire(
        promoted_owner.clone(),
        80,
        vec![entry(tenant("recovered"), 80)],
    )
    .expect("valid promoted owner's table");
    // A follower may query the promoted owner before its first full publication arrives.
    follower.replace_view(recovered);
    assert_eq!(follower.view.load().owner.as_ref(), Some(&promoted_owner));
    assert!(follower.view.load().entry(&tenant("old")).is_none());
    assert!(follower.view.load().entry(&tenant("recovered")).is_some());

    // A delayed query from that same owner must not roll back its newer publication.
    let delayed =
        BranchTableView::replace_from_wire(promoted_owner, 79, vec![entry(tenant("obsolete"), 79)])
            .expect("valid delayed table");
    follower.replace_view(delayed);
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

    let first = BranchTableView::default()
        .apply(&created_a.publication.expect("first creation"))
        .expect("valid first publication")
        .apply(&created_b.publication.expect("second creation"))
        .expect("valid second publication");
    let after = first.apply(&publication).expect("valid atomic publication");
    assert!(after.entry(&a).is_some());
    assert!(after.entry(&b).is_none());
    assert!(after.entry(&c).is_some());
    assert_eq!(after.version, publication.version);
    assert_eq!(
        after
            .apply(&publication)
            .expect("duplicate is idempotent")
            .version,
        publication.version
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
    let before = created
        .iter()
        .fold(BranchTableView::default(), |view, change| {
            view.apply(change).expect("each creation applies")
        });
    let after = before.apply(&removed).expect("the removal applies");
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
    let follower = BranchTableView::default()
        .apply(&created.publication.expect("creation was published"))
        .expect("create")
        .apply(&publication)
        .expect("keep");
    assert_eq!(follower.branches.len(), 1);
    assert_eq!(
        follower
            .decided()
            .next()
            .and_then(|(key, _)| key.inherited_origin()),
        new.inherited_origin(),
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
fn a_released_key_survives_expiry_until_the_claimant_forgets_it() {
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
    let (released, draining) = owner.release(&a);
    assert!(matches!(
        released,
        PartitionClaimOutcome::Released(ReleasedKey::Branch(_))
    ));
    let draining = draining.expect("first release publishes a drain");
    assert_eq!(draining.changes[0].kind, BranchDecisionKind::Drain);
    assert!(
        owner.release(&a).1.is_none(),
        "retry must keep the same lifetime"
    );
    assert!(
        owner.expire(at(20)).is_none(),
        "a claim cannot lose the held key"
    );
    assert_eq!(owner.registry.incarnation_of(&a), Some(incarnation));
    let removed = owner.forget(&a).expect("forget publishes removal");
    assert_eq!(removed.changes[0].kind, BranchDecisionKind::Remove);
    assert!(owner.forget(&a).is_none(), "forget is idempotent");
    let after = BranchTableView::default()
        .apply(&created.publication.expect("creation was published"))
        .expect("create")
        .apply(&draining)
        .expect("drain")
        .apply(&removed)
        .expect("remove");
    assert!(after.entry(&a).is_none());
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

fn wasm_processor(name: &str) -> ModelName {
    ModelName::from(&nervix_models::WasmProcessorName::parse(name).expect("valid processor"))
}

fn wasm_generation(value: u64) -> WasmStateGeneration {
    WasmStateGeneration::try_from(value).expect("a positive generation")
}

/// What a lifetime records about WASM guest state belongs to that lifetime: the owner changes it
/// only for the lifetime it holds, publishes each change as a `Record` decision a follower's view
/// applies, saves it with its registry, and a returning key starts without it.
#[test]
fn a_lifetimes_wasm_record_changes_only_for_that_lifetime_and_ends_with_it() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(4).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let guest = wasm_processor("guest");
    let a = tenant("A");
    let created = owner.place(a.clone(), at(1));
    let view = BranchTableView::default()
        .apply(
            &created
                .publication
                .expect("a new key publishes its creation"),
        )
        .expect("valid creation");

    let other_lifetime = created
        .incarnation
        .checked_add(1)
        .expect("a bounded test incarnation");
    assert!(
        owner
            .change_wasm_record(&a, other_lifetime, |record| {
                record.begin_generation(guest.clone(), wasm_generation(2))
            })
            .is_none(),
        "a record of another lifetime of the key is not this one's"
    );

    let version = owner.registry.version();
    let (began, publication) = owner
        .change_wasm_record(&a, created.incarnation, |record| {
            record.begin_generation(guest.clone(), wasm_generation(2))
        })
        .expect("the owner holds the lifetime");
    assert!(began);
    let publication = publication.expect("a changed record is published");
    assert!(
        owner.registry.version() > version,
        "a changed record is a lifecycle change the next save records"
    );
    assert_eq!(publication.changes.len(), 1);
    assert_eq!(publication.changes[0].kind, BranchDecisionKind::Record);
    assert_eq!(
        publication.changes[0].wasm.generation_of(&guest),
        Some(wasm_generation(2))
    );
    let followed = view
        .apply(&publication)
        .expect("a valid record publication");
    assert_eq!(
        followed
            .entry(&a)
            .expect("the branch stays decided")
            .wasm
            .generation_of(&guest),
        Some(wasm_generation(2))
    );
    let saved = owner
        .registry
        .snapshot_entries_with(BranchWasmStates::clone);
    assert_eq!(
        saved[0].wasm.generation_of(&guest),
        Some(wasm_generation(2))
    );

    let (_, unchanged) = owner
        .change_wasm_record(&a, created.incarnation, |record| {
            record.begin_generation(guest.clone(), wasm_generation(2))
        })
        .expect("the owner holds the lifetime");
    assert!(unchanged.is_none(), "an unchanged record publishes nothing");

    owner.registry.remove(&a);
    owner.table.branches.remove(&a);
    let returned = owner.place(a.clone(), at(2));
    assert_eq!(
        owner
            .registry
            .get(&a)
            .expect("the returning key has a new lifetime")
            .generation_of(&guest),
        None
    );
    assert_ne!(returned.incarnation, created.incarnation);
}

/// A processor that left the schedule takes its records with it; the records of the processors
/// that remain stay, and the owner resynchronizes its followers with the changed entries.
#[test]
fn a_processor_that_left_the_schedule_leaves_no_record_in_any_lifetime() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(4).expect("positive limit"),
        std::time::Duration::from_secs(60),
        Vec::new(),
        BranchRegistry::new(),
    );
    let kept = wasm_processor("kept");
    let dropped = wasm_processor("dropped");
    let a = tenant("A");
    let created = owner.place(a.clone(), at(1));
    owner
        .change_wasm_record(&a, created.incarnation, |record| {
            record.begin_generation(kept.clone(), wasm_generation(2));
            record.begin_generation(dropped.clone(), wasm_generation(3));
        })
        .expect("the owner holds the lifetime");
    owner.needs_resync = false;

    owner.forget_wasm_records_except(&BTreeSet::from([kept.clone()]));

    let record = owner.registry.get(&a).expect("the lifetime remains");
    assert_eq!(record.generation_of(&kept), Some(wasm_generation(2)));
    assert_eq!(record.generation_of(&dropped), None);
    assert_eq!(
        owner.table.branches.get(&a).map(|entry| entry.wasm.clone()),
        Some(BranchWasmStates::clone(&record))
    );
    assert!(owner.needs_resync);

    owner.needs_resync = false;
    owner.forget_wasm_records_except(&BTreeSet::from([kept]));
    assert!(
        !owner.needs_resync,
        "nothing left to forget changes nothing"
    );
}
