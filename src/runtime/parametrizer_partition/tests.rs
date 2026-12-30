use meticulous::ResultExt as _;
use nervix_models::FieldName;

use super::{test_fixtures::test_table, *};
use crate::runtime_schema::RuntimeValue;

pub(super) fn tenant(name: &str) -> BranchKey {
    BranchKey::from_fields([(
        FieldName::parse("tenant").expect("valid test field"),
        RuntimeValue::String(name.to_owned()),
    )])
    .assured("one field forms a branch key")
}

/// `key` as the table of a test partition holds it.
pub(super) fn ordered(key: &BranchKey) -> OrderedBranchKey {
    tenant_order()
        .ordered(key.clone())
        .assured("a test key names one tenant")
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
        view: ViewGeneration(1),
        clock: &clock,
        former: &former,
        unnamed: counted_view::UnnamedLifetimes::OverOncePassed,
    };
    view.apply(publication, &counts)
        .expect("the owner's next publication applies")
        .view
}

/// The view of a follower that heard the owner's `publications` from the first one on.
fn followed_after<'a>(
    publications: impl IntoIterator<Item = &'a BranchTablePublication>,
) -> BranchTableView {
    publications.into_iter().fold(
        BranchTableView::empty(tenant_order()),
        |view, publication| after(&view, publication),
    )
}

#[test]
fn promoted_owner_replaces_a_followers_newer_but_obsolete_table() {
    let lost_owner = ClusterNodeName::parse("node-3").expect("valid node");
    let promoted_owner = ClusterNodeName::parse("node-2").expect("valid node");
    let follower = ParametrizerPartitionService::new(
        subject(),
        None,
        lost_owner.clone(),
        tenant_order(),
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
        Some(NonZeroUsize::new(2).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let c = tenant("C");
    let created_a = owner.place(ordered(&a), at(1));
    let created_b = owner.place(ordered(&b), at(2));
    owner.place(ordered(&a), at(3));
    let created_c = owner.place(ordered(&c), at(4));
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
}

#[test]
fn lowering_a_partition_share_removes_its_oldest_branches_without_another_record() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        Some(NonZeroUsize::new(3).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let c = tenant("C");
    let created = [
        owner
            .place(ordered(&a), at(1))
            .publication
            .expect("A is new"),
        owner
            .place(ordered(&b), at(2))
            .publication
            .expect("B is new"),
        owner
            .place(ordered(&c), at(3))
            .publication
            .expect("C is new"),
    ];
    owner.limit = Some(NonZeroUsize::new(1).expect("positive share"));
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
        Some(NonZeroUsize::new(3).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let c = tenant("C");
    owner.place(ordered(&a), at(1));
    owner.place(ordered(&b), at(2));
    owner.place(ordered(&c), at(3));
    owner.limit = Some(NonZeroUsize::new(1).expect("positive share"));
    let kept = owner.place(ordered(&a), at(4));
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
        Some(NonZeroUsize::new(2).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let a = tenant("A");
    let b = tenant("B");
    owner.place(ordered(&a), at(1));
    let b_incarnation = owner.place(ordered(&b), at(1)).incarnation;
    owner.place(ordered(&a), at(1));
    owner.place(ordered(&tenant("C")), at(1));
    assert!(owner.registry.contains_key(&a));
    assert!(!owner.registry.contains_key(&b));

    owner.place(ordered(&b), at(2));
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
        Some(NonZeroUsize::new(2).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let old = key(7, 1);
    let new = key(13, 2);
    let created = owner.place(ordered(&old), at(1));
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
    let kept = follower.branches.checked();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].0.inherited_origin(), new.inherited_origin());
}

#[test]
fn a_delayed_older_report_does_not_change_lru_order() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        Some(NonZeroUsize::new(2).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let a_incarnation = owner.place(ordered(&a), at(1)).incarnation;
    owner.place(ordered(&b), at(2));
    assert!(owner.report(&a, a_incarnation, at(0)).0);
    owner.place(ordered(&tenant("C")), at(3));
    assert!(!owner.registry.contains_key(&a));
    assert!(owner.registry.contains_key(&b));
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
            tenant_order(),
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
        Some(NonZeroUsize::new(2).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let a = tenant("A");
    let b = tenant("B");
    let c = tenant("C");
    owner.place(ordered(&a), at(1));
    owner.place(ordered(&b), at(2));
    let publication = owner.admit_claimed(ordered(&c), at(3), 100, vec![Unit::SINGLE]);
    assert_eq!(publication.changes[0].kind, BranchDecisionKind::Remove);
    assert_eq!(publication.changes[1].kind, BranchDecisionKind::Create);
    assert!(!owner.registry.contains_key(&a));
    assert!(owner.registry.contains_key(&b));
    assert_eq!(owner.registry.incarnation_of(&c), Some(100));
    let owed = owner.table.owed_forget(&c);
    assert_eq!(
        owed.map(|owed| owed.as_ref()),
        Some(&OwedForget {
            holders: vec![Unit::SINGLE],
            since: owner.registry.version(),
        }),
        "the partition it came from forgets it once this registry is on every replica"
    );
}
#[test]
fn older_epoch_report_does_not_downgrade_confirmed_inherited_origin() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        Some(NonZeroUsize::new(4).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let epoch1 = PartitionEpochNumber::FIRST;
    let epoch2 = epoch1.next();
    let key_epoch1 = crate::runtime::test_fixtures::inherited_tenant_key("alpha", 2, epoch1);
    let key_epoch2 = crate::runtime::test_fixtures::inherited_tenant_key("alpha", 2, epoch2);

    let placed = owner.place(ordered(&key_epoch1), at(1));
    assert_eq!(
        owner
            .registry
            .stored_key(&key_epoch1)
            .and_then(BranchKey::inherited_origin)
            .map(|origin| origin.epoch),
        Some(epoch1)
    );

    // An epoch-2 report upgrades the stored origin to epoch 2.
    let (accepted, publication) = owner.report(&key_epoch2, placed.incarnation, at(2));
    assert!(accepted);
    assert!(publication.is_some());
    assert_eq!(
        owner
            .registry
            .stored_key(&key_epoch1)
            .and_then(BranchKey::inherited_origin)
            .map(|origin| origin.epoch),
        Some(epoch2)
    );

    // A later-timestamp report carrying an older epoch (e.g., an epoch-1 window closing after
    // epoch-2 input already confirmed the key here) must not downgrade the origin back to epoch 1.
    let (accepted, publication) = owner.report(&key_epoch1, placed.incarnation, at(3));
    assert!(accepted);
    assert!(
        publication.is_none(),
        "an older-epoch report must not overwrite a newer-epoch origin"
    );
    assert_eq!(
        owner
            .registry
            .stored_key(&key_epoch1)
            .and_then(BranchKey::inherited_origin)
            .map(|origin| origin.epoch),
        Some(epoch2)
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
        Some(NonZeroUsize::new(4).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let guest = wasm_processor("guest");
    let a = tenant("A");
    let created = owner.place(ordered(&a), at(1));
    let clock = clock_at(at(0));
    let former = FormerViews::default();
    let counts = ViewCounts {
        view: crate::runtime::branch_work::ViewGeneration(1),
        clock: &clock,
        former: &former,
        unnamed: counted_view::UnnamedLifetimes::OverOncePassed,
    };
    let view = BranchTableView::empty(tenant_order())
        .apply(
            &created
                .publication
                .expect("a new key publishes its creation"),
            &counts,
        )
        .expect("valid creation")
        .view;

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
        .apply(&publication, &counts)
        .expect("a valid record publication")
        .view;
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
    owner.table.remove(&a);
    let returned = owner.place(ordered(&a), at(2));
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
/// that remain stay, and the owner's table moves to a revision no follower confirmed, so each one
/// gets the changed entries.
#[test]
fn a_processor_that_left_the_schedule_leaves_no_record_in_any_lifetime() {
    let mut owner = ParametrizerPartition::new(
        subject(),
        Some(NonZeroUsize::new(4).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let kept = wasm_processor("kept");
    let dropped = wasm_processor("dropped");
    let a = tenant("A");
    let created = owner.place(ordered(&a), at(1));
    owner
        .change_wasm_record(&a, created.incarnation, |record| {
            record.begin_generation(kept.clone(), wasm_generation(2));
            record.begin_generation(dropped.clone(), wasm_generation(3));
        })
        .expect("the owner holds the lifetime");
    let before = owner.table.version;

    owner.forget_wasm_records_except(&BTreeSet::from([kept.clone()]));

    let record = owner.registry.get(&a).expect("the lifetime remains");
    assert_eq!(record.generation_of(&kept), Some(wasm_generation(2)));
    assert_eq!(record.generation_of(&dropped), None);
    assert_eq!(
        owner.table.entry(&a).map(|entry| entry.wasm),
        Some(BranchWasmStates::clone(&record))
    );
    assert!(owner.table.version > before);
    assert_eq!(owner.table.version, owner.registry.version());

    let settled = owner.table.version;
    owner.forget_wasm_records_except(&BTreeSet::from([kept]));
    assert_eq!(
        owner.table.version, settled,
        "nothing left to forget changes nothing"
    );
}
