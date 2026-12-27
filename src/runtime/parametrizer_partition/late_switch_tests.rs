use super::*;

/// Once a node builds the next epoch's owner for a partition, the former epoch's owner rests for
/// new placements (refusing late-switching nodes with `MovingUnit` so they carry the batch across
/// their swap) and forwards activity reports for already-known branches into its local successor
/// before answering.
#[nervix_primitives::test]
async fn a_former_owner_refuses_place_and_forwards_report_once_its_successor_is_built() {
    let warm = (0_u32..)
        .map(|i| tenant(&format!("stay-warm-{i}")))
        .find(|key| Partitions::Two.unit_of(key) == Partitions::FourGrownFromTwo.unit_of(key))
        .expect("a key stays in its partition across 2 -> 4");
    let unit = Partitions::Two.unit_of(&warm);
    let planned = PlannedMove::of(Declaration::of(Partitions::Two), unit).await;
    let node_1 = named::<ClusterNodeName>("node-1");
    let subject_epoch_1 = planned.subject(unit);
    let old_service = planned.partition(unit).service;

    let incarnation = planned
        .place(&warm, at(1))
        .await
        .expect("epoch 1 owner decides before count switch");
    let before = Registry::of(&TestBranchPartition {
        service: old_service.clone(),
    })
    .await;

    planned
        .install(Declaration::of(Partitions::FourGrownFromTwo).schedule(None))
        .await;
    let new_service = planned.partition(unit).service;

    let acme = tenant("acme");
    let place_failure = planned
        .runtime
        .answer_branch_ownership(
            &node_1,
            BranchOwnershipRequest::Place {
                subject: subject_epoch_1.clone(),
                key: BranchKey::to_remote_key(&Some(acme)),
                source: node_1.clone(),
                request: 7,
                mode: BranchPlaceMode::EvictBusy,
                accepted_at: at(2),
            },
        )
        .await
        .expect_err("former owner with successor must refuse place");
    assert!(
        matches!(
            place_failure,
            RemoteOperationFailure::NotReady {
                subject: RemoteOperationSubject::MovingUnit { .. }
            }
        ),
        "expected resting MovingUnit refusal on place, got {place_failure:?}"
    );
    assert_eq!(
        Registry::of(&TestBranchPartition {
            service: old_service.clone(),
        })
        .await,
        before,
        "refused place must not mutate former owner registry"
    );

    let report_answer = planned
        .runtime
        .answer_branch_ownership(
            &node_1,
            BranchOwnershipRequest::Report {
                subject: subject_epoch_1,
                key: BranchKey::to_remote_key(&Some(warm.clone())),
                incarnation,
                source: BranchActivitySource::EntrypointInput,
                accepted_at: at(3),
            },
        )
        .await
        .expect("former owner with local successor must forward known-branch activity report");
    assert_eq!(report_answer, BranchOwnershipAnswer::Reported);

    let successor_activity = new_service
        .owner
        .lock()
        .await
        .as_ref()
        .expect("epoch 2 owner exists")
        .registry
        .snapshot_entries()
        .into_iter()
        .find(|entry| entry.key == warm)
        .expect("successor holds warm")
        .last_ingestion;
    assert_eq!(
        successor_activity,
        at(3),
        "forwarded activity report must update the successor owner's last_ingestion"
    );
}

/// Once a partition's successor is built, the former owner skips TTL expiry, branch-limit
/// eviction, and registry persistence so it never diverges from its successor.
#[nervix_primitives::test]
async fn a_former_owner_skips_ttl_expiry_and_limit_eviction_once_its_successor_is_built() {
    const SCAN: Duration = Duration::from_millis(20);
    let first = tenant("warm");
    let unit = Partitions::Two.unit_of(&first);
    let second = (0_u32..)
        .map(|i| tenant(&format!("peer-{i}")))
        .find(|key| Partitions::Two.unit_of(key) == unit)
        .expect("two partitions share the key space");
    let planned = PlannedMove::with_settings(
        Declaration::of(Partitions::Two),
        unit,
        settings_scanning_every(SCAN),
    )
    .await;
    let old_service = planned.partition(unit).service;
    planned
        .place(&first, at(1))
        .await
        .expect("epoch 1 owner places first key");
    planned
        .place(&second, at(2))
        .await
        .expect("epoch 1 owner places second key");
    let before = Registry::of(&TestBranchPartition {
        service: old_service.clone(),
    })
    .await;

    planned
        .install(Declaration::of(Partitions::FourGrownFromTwo).schedule(None))
        .await;

    {
        let mut guard = old_service.owner.lock().await;
        let owner = guard.as_mut().expect("former owner still exists");
        assert!(owner.has_successor);
        owner.ttl = Duration::ZERO;
        owner.limit = Some(NonZeroUsize::new(1).expect("positive limit"));
        owner.limit_needs_trim = true;
        planned
            .runtime
            .enforce_installed_partition_limit(owner, Some(&old_service))
            .expect("limit enforcement succeeds as a no-op while superseded");
        let saved = planned
            .runtime
            .persist_partition_registry(owner)
            .expect("superseded persistence succeeds as Superseded");
        assert_eq!(saved, RegistrySave::Superseded);
    }

    sleep(
        SCAN.checked_mul(10)
            .expect("ten short scans fit a duration"),
    )
    .await;
    assert_eq!(
        Registry::of(&TestBranchPartition {
            service: old_service,
        })
        .await,
        before,
        "resting former owner must not expire or evict branches"
    );
}

/// Rolling back a partition count switch restores the former owner, clears `has_successor`,
/// announces `HoldEnded` to waiting callers, and preserves every branch decided before the switch.
#[nervix_primitives::test]
async fn a_rolled_back_partition_count_switch_unrests_the_former_owner_and_wakes_waiters() {
    let warm = tenant("warm");
    let unit = Partitions::Two.unit_of(&warm);
    let planned = PlannedMove::of(Declaration::of(Partitions::Two), unit).await;
    let domain = domain("default");
    let old_service = planned.partition(unit).service;

    planned
        .place(&warm, at(1))
        .await
        .expect("epoch 1 owner places warm");

    let snapshot = planned
        .runtime
        .snapshot_parametrizer_partition_services(&domain);
    planned
        .install(Declaration::of(Partitions::FourGrownFromTwo).schedule(None))
        .await;
    assert!(
        matches!(
            planned
                .runtime
                .partition_owner_readiness(&old_service)
                .await,
            OwnerReadiness::Rests
        ),
        "former owner rests after successor is built"
    );

    let mut hold_watch = planned
        .runtime
        .inner
        .handoff_releases
        .subscribe(HandoffRelease::HoldEnded);
    planned
        .runtime
        .restore_parametrizer_partition_services(&domain, snapshot)
        .await;
    timeout(WAIT, hold_watch.changed())
        .await
        .expect("rollback announces HoldEnded to wake resting waiters");

    let acme = tenant("acme");
    {
        let mut owner = planned
            .runtime
            .partition_owner_for_request(&old_service)
            .await
            .expect("restored former owner decides again");
        assert!(!owner.has_successor);
        let ordered = owner
            .table
            .ordered(acme.clone())
            .expect("key orders under tenant_key");
        owner.place(ordered, at(2));
    }
    let after = Registry::of(&TestBranchPartition {
        service: old_service,
    })
    .await;
    assert!(after.names(&warm), "warm branch survives rollback");
    assert!(after.names(&acme), "new branch places after rollback");
}

/// A newly built successor defers branch TTL expiry while cluster activation is pending and for
/// one full TTL window after activation so waiting activity from late-switching servers arrives
/// before any retained branch expires.
#[nervix_primitives::test]
async fn a_new_epoch_owner_defers_ttl_expiry_until_cluster_activation_and_grace_window() {
    const SCAN: Duration = Duration::from_millis(20);
    let warm = (0_u32..)
        .map(|i| tenant(&format!("stay-{i}")))
        .find(|key| Partitions::Two.unit_of(key) == Partitions::FourGrownFromTwo.unit_of(key))
        .expect("some key stays in the same partition when growing from two to four");
    let unit = Partitions::Two.unit_of(&warm);
    let planned = PlannedMove::with_settings(
        Declaration::of(Partitions::Two),
        unit,
        settings_scanning_every(SCAN),
    )
    .await;
    let domain = domain("default");
    planned
        .place(&warm, at(1))
        .await
        .expect("epoch 1 owner places warm");

    planned
        .install(Declaration::of(Partitions::FourGrownFromTwo).schedule(None))
        .await;
    let subject_epoch_2 = BranchPartitionSubject {
        domain: domain.clone(),
        parametrizer: named("by_tenant"),
        unit,
        epoch: PartitionEpochNumber::FIRST.next(),
    };
    let new_service = planned
        .runtime
        .branch_partition_service(&subject_epoch_2)
        .expect("epoch 2 service is installed");
    {
        let mut guard = new_service.owner.lock().await;
        let owner = guard.as_mut().expect("epoch 2 owner runs here");
        assert!(owner.awaiting_activation);
        owner.ttl = Duration::from_millis(120);
    }

    sleep(Duration::from_millis(250)).await;
    assert!(
        new_service.view.load().entry(&warm).is_some(),
        "successor must not expire retained branches before cluster activation"
    );

    let mut removals = new_service.changes();
    planned
        .runtime
        .retire_previous_parametrizer_partitions(None)
        .await;
    {
        let guard = new_service.owner.lock().await;
        let owner = guard.as_ref().expect("epoch 2 owner runs here");
        assert!(!owner.awaiting_activation);
        assert!(owner.activation_floor.is_some());
    }
    sleep(Duration::from_millis(30)).await;
    assert!(
        new_service.view.load().entry(&warm).is_some(),
        "successor must keep retained branches during the post-activation grace window"
    );

    timeout(WAIT, async {
        while new_service.view.load().entry(&warm).is_some() {
            removals
                .changed()
                .await
                .expect("partition service announces removals");
        }
    })
    .await
    .expect("idle retained branch expires once the post-activation grace window passes");
}
