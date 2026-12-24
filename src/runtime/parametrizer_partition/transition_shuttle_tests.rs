//! What a parametrizer partition answers and keeps while another one claims a key from it, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a partition the leader found settled answers every step of a
//!   claimant that has yet to leave the transition, whenever the partition itself leaves it, and
//!   that no such step touches a branch the partition keeps. The invariant that a claim in the
//!   transition, a repeated step included, never takes a branch the partition has for a record of
//!   its own. The invariant that the copies two partitions of a paused domain make of themselves
//!   hold a key that moves between them at least once.
//! - **Depends on.** The production partition owner, its published holdings, its claims, the copy it
//!   makes of itself, the retirement of its transition, the domain status this node has installed
//!   and the server Shuttle runner.
//! - **Must not know.** How the leader finds a transition settled, how a backup pauses a domain or
//!   asks for a copy, or how a request crosses nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU16;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{
    PartitionCatalogKey, PartitionTransitionAnswer, PartitionTransitionRequest,
};
use nervix_model_harness::shuttle::{check_interleavings, check_pct, check_random};
use nervix_models::{DomainStatus, ResolvedParametrizerPartitions};

use super::{
    paused_takeover_tests::copied_branches,
    tests::{at, tenant},
    transition_tests::{changed_epoch, first_epoch, inherited, inherited_tenant, scheduled},
    *,
};
use crate::{
    registry::ExecutionRevision,
    runtime::{
        domain_execution::DomainRoutingSnapshot,
        test_fixtures::{
            domain, install_test_domain_revision, install_test_domain_status,
            install_unpaced_test_domain, let_the_raced_work_go_on, named,
        },
    },
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

fn partitions(count: u16) -> ResolvedParametrizerPartitions {
    ResolvedParametrizerPartitions::Direct(
        NonZeroU16::new(count).assured("the model counts are positive"),
    )
}

/// Takes `owner` into the change of its parametrizer's partitions from `from` to `to`.
fn begin_transition(
    runtime: &Runtime,
    owner: &mut ParametrizerPartition,
    from: ResolvedParametrizerPartitions,
    to: ResolvedParametrizerPartitions,
) {
    let subject = owner.subject.clone();
    owner.transition = Some(OwnerTransition::begin(
        runtime,
        &subject,
        UnitPartitionTransition {
            parametrizer: subject.parametrizer.clone(),
            epoch: subject.epoch,
            current: RelayPartitioning::of_partitions(to),
            previous: RelayPartitioning::of_partitions(from),
            unit: subject.unit,
        },
        Arc::default(),
        &owner.registry,
    ));
}

/// Partition `holder` of a parametrizer whose count changes from `from` to `to` keeps `kept` and
/// holds nothing else. It leaves the transition while partition `claimant` asks it about
/// `demanded`, as a node that retires the transition later goes on doing.
fn a_leaving_partition_answers_its_claimant(
    from: u16,
    to: u16,
    holder: Unit,
    claimant: Unit,
    kept: Option<&'static str>,
    demanded: &'static str,
) {
    shuttle::future::block_on(async move {
        let runtime = Runtime::default();
        let domain = domain("default");
        let parametrizer = named::<ParametrizerName>("by_tenant");
        let entity = NodeRef::new(ModelKind::Parametrizer, ModelName::from(&parametrizer));
        let partition = runtime.install_test_owned_branch_partition(
            &domain,
            &parametrizer,
            holder,
            named("node-1"),
        );
        if let Some(kept) = kept {
            partition.place(&tenant(kept), at(1)).await;
        }
        let service = partition.service;
        {
            let mut guard = service.owner.lock().await;
            let owner = guard.as_mut().assured("this node owns the partition");
            begin_transition(&runtime, owner, partitions(from), partitions(to));
        }

        let retiring = {
            let runtime = runtime.clone();
            let domain = domain.clone();
            let entity = entity.clone();
            nervix_primitives::task::spawn(async move {
                let units = partitions(to).units().into_iter().collect::<BTreeSet<_>>();
                runtime
                    .retire_partition_owner_transitions(&domain, &entity, &units)
                    .await;
            })
        };
        let subject = PartitionClaimSubject {
            domain,
            entity,
            epoch: service.subject.epoch,
            holder,
            claimant,
        };
        let key = tenant(demanded);
        let located = runtime
            .answer_partition_transition(PartitionTransitionRequest::Locate {
                subject: subject.clone(),
                fingerprint: key.fingerprint(),
            })
            .await;
        assert_eq!(located, Ok(PartitionTransitionAnswer::Located(None)));
        let catalog = runtime
            .answer_partition_transition(PartitionTransitionRequest::CatalogShard {
                subject: subject.clone(),
                after: None,
            })
            .await;
        let Ok(PartitionTransitionAnswer::CatalogShard(shard)) = catalog else {
            panic!("the partition refused its claimant's catalog: {catalog:?}");
        };
        assert!(shard.keys.is_empty() && shard.next.is_none());
        let released = runtime
            .answer_partition_transition(PartitionTransitionRequest::Release {
                subject: subject.clone(),
                key: BranchKey::to_remote_key(&Some(key.clone())),
            })
            .await;
        assert_eq!(
            released,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::NotHeld
            ))
        );
        let forgotten = runtime
            .answer_partition_transition(PartitionTransitionRequest::Forget {
                subject,
                keys: vec![PartitionCatalogKey::from(&key)],
            })
            .await;
        assert_eq!(forgotten, Ok(PartitionTransitionAnswer::Forgotten));
        retiring.await.assured(MODEL_TASK_JOINS);

        let guard = service.owner.lock().await;
        let owner = guard.as_ref().assured("the partition keeps its owner");
        assert_eq!(owner.registry.len(), usize::from(kept.is_some()));
        if let Some(kept) = kept {
            assert!(
                owner.transition.is_none(),
                "a partition that stays scheduled left the transition"
            );
            assert!(
                owner
                    .table
                    .branches
                    .get(&tenant(kept))
                    .is_some_and(|entry| !entry.draining),
                "a late claim drained a branch the partition keeps"
            );
        }
    });
}

/// Partition 1 of four stays scheduled when the count grows to eight. It keeps gamma, and answers
/// partition 5, which asks it for beta.
#[test]
fn shuttle_a_partition_leaving_its_transition_never_refuses_a_late_claimant() {
    check_interleavings(|| {
        a_leaving_partition_answers_its_claimant(
            4,
            8,
            Unit::partition(1),
            Unit::partition(5),
            Some("gamma"),
            "beta",
        );
    });
}

/// Partition 5 of eight is dropped when the count shrinks to four. Its service is set aside, and
/// answers partition 1, which asks it for beta, wherever the request finds it.
#[test]
fn shuttle_a_partition_set_aside_by_a_retirement_never_refuses_a_late_claimant() {
    check_interleavings(|| {
        a_leaving_partition_answers_its_claimant(
            8,
            4,
            Unit::partition(5),
            Unit::partition(1),
            None,
            "beta",
        );
    });
}

/// Partition 1 holds acme when its topic grows from four partitions to eight. Partition 5 takes the
/// key over, and asks twice to have it forgotten because the first answer was lost. An older record
/// of acme reaches partition 1 at any moment of that. It is refused while the key waits to be
/// forgotten. Otherwise the branch it gets is the partition's own, and no step of the claim takes it.
#[test]
fn shuttle_a_claim_never_takes_the_branch_an_older_record_got() {
    const OWNED: &str = "this node owns the partition";
    check_interleavings(|| {
        shuttle::future::block_on(async move {
            let runtime = Runtime::default();
            let epoch = changed_epoch(inherited(4), inherited(8));
            let service = runtime
                .install_test_owned_branch_partition(
                    &domain("default"),
                    &named("by_tenant"),
                    Unit::partition(1),
                    named("node-1"),
                )
                .service;
            {
                let mut guard = service.owner.lock().await;
                let owner = guard.as_mut().assured(OWNED);
                owner.place(
                    inherited_tenant("acme", 1, &first_epoch(inherited(4))),
                    at(1),
                );
                begin_transition(&runtime, owner, inherited(4), inherited(8));
            }

            let claiming = {
                let service = service.clone();
                let claimed = inherited_tenant("acme", 5, &epoch);
                nervix_primitives::task::spawn(async move {
                    for step in [
                        PartitionClaimStep::Release,
                        PartitionClaimStep::Forget,
                        PartitionClaimStep::Forget,
                    ] {
                        let mut guard = service.owner.lock().await;
                        let owner = guard.as_mut().assured(OWNED);
                        match step {
                            PartitionClaimStep::Release => {
                                owner.release(&claimed);
                            }
                            PartitionClaimStep::Forget => {
                                owner.forget(&claimed);
                            }
                        }
                    }
                })
            };
            let named_by_an_older_record = inherited_tenant("acme", 1, &epoch);
            let placed = {
                let mut guard = service.owner.lock().await;
                let owner = guard.as_mut().assured(OWNED);
                if owner.table.is_draining(&named_by_an_older_record) {
                    None
                } else {
                    let placed = owner.place(named_by_an_older_record.clone(), at(2));
                    Some(placed.incarnation)
                }
            };
            claiming.await.assured(MODEL_TASK_JOINS);

            let guard = service.owner.lock().await;
            let owner = guard.as_ref().assured(OWNED);
            assert_eq!(
                owner.registry.incarnation_of(&named_by_an_older_record),
                placed,
                "the partition keeps exactly the branch the record got"
            );
            assert!(!owner.table.is_draining(&named_by_an_older_record));
        });
    });
}

/// What takes a key over from the partition that held it before the change.
#[derive(Clone, Copy)]
enum Takeover {
    /// The new partition's maintenance, which takes over every key another partition holds for it.
    Maintenance,
    /// A record of the key, which gets its branch at once.
    Demand,
}

/// A parametrizer went from one partition to two. The first still holds gamma and beta, which belong
/// to the second now. The second has taken beta over but restarted before the first forgot it, so
/// only the first's catalog still says that this is left to do. The catalog names beta last, so
/// nothing else has the second read it again if beta's forget is withheld.
///
/// A backup pauses the domain, then has the nodes of both partitions copy them, each in its own
/// time. The runtime stands for the node of the second partition, so its capture begins with that
/// partition's copy. At any moment of this, `takeover` moves gamma. The first partition is copied
/// beside all that and once more at the end, when `takeover` has gone as far as it can. Either copy
/// and the second partition's hold both keys between them. Once the domain runs again, each key ends
/// in its new partition alone.
fn keys_moving_around_a_pause_are_in_a_copy(takeover: Takeover) {
    const OWNED: &str = "this node owns the partition";
    const RELEASED: &str = "the former partition releases a key it holds";
    shuttle::future::block_on(async move {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let scheduled = scheduled(&changed_epoch(partitions(1), partitions(2)));
        runtime.install_schedule_state_identities(&scheduled);
        install_test_domain_revision(
            &runtime,
            &domain,
            ExecutionRevision::from_scheduled(&scheduled)
                .assured("the fixture schedules a complete domain revision"),
            DomainRoutingSnapshot::default(),
        );
        let parametrizer = named::<ParametrizerName>("by_tenant");
        let (gamma, beta) = (tenant("gamma"), tenant("beta"));
        assert!(
            gamma.fingerprint() < beta.fingerprint(),
            "a catalog names its keys in this order"
        );
        let install = async |unit| {
            let partition = runtime.install_test_owned_branch_partition(
                &domain,
                &parametrizer,
                unit,
                named("node-1"),
            );
            {
                let mut guard = partition.service.owner.lock().await;
                let owner = guard.as_mut().assured(OWNED);
                // The owner walks its table in the order of the table's hash seed. A random seed
                // would have two runs of one schedule come to gamma and beta in different orders.
                owner.table.branches =
                    BranchMap::with_hasher(ahash::RandomState::with_seeds(0, 0, 0, 0));
            }
            if unit == Unit::SINGLE {
                partition.place(&gamma, at(1)).await;
                partition.place(&beta, at(1)).await;
            }
            let service = partition.service;
            let mut guard = service.owner.lock().await;
            let owner = guard.as_mut().assured(OWNED);
            begin_transition(&runtime, owner, partitions(1), partitions(2));
            drop(guard);
            service
        };
        let former = install(Unit::SINGLE).await;
        let current = install(Unit::partition(1)).await;
        {
            let turn = current.claims.lock().await;
            runtime
                .claim_partition_key(&current, &turn, &beta, None)
                .await
                .assured(RELEASED)
                .assured(RELEASED);
            let mut guard = current.owner.lock().await;
            let owner = guard.as_mut().assured(OWNED);
            let entry = owner.table.branches.get_mut(&beta);
            entry
                .assured("the second partition took the key over")
                .pending_forget = None;
        }
        let clock = runtime
            .domain_clock_lifecycle(&domain)
            .assured("this node has the domain");

        let taking_over = {
            let runtime = runtime.clone();
            let clock = clock.clone();
            let current = current.clone();
            let gamma = gamma.clone();
            nervix_primitives::task::spawn(async move {
                let_the_raced_work_go_on().await;
                match takeover {
                    Takeover::Maintenance => runtime.claim_moved_keys(&current, &clock).await,
                    Takeover::Demand => {
                        let turn = current.claims.lock().await;
                        let former = runtime
                            .claim_partition_key(&current, &turn, &gamma, Some(at(2)))
                            .await
                            .assured(RELEASED)
                            .assured(RELEASED);
                        runtime
                            .forget_claimed_partition_key(&current, &turn, &gamma, former)
                            .await
                            .assured("the former partition answers");
                    }
                }
            })
        };
        install_test_domain_status(&runtime, &domain, DomainStatus::Paused);
        let copies = [Unit::SINGLE, Unit::partition(1)].map(|unit| {
            let runtime = runtime.clone();
            let domain = domain.clone();
            nervix_primitives::task::spawn(async move {
                let_the_raced_work_go_on().await;
                if unit != Unit::SINGLE {
                    runtime
                        .hold_domain_for_capture(&domain)
                        .assured("this node has the domain");
                }
                copied_branches(&runtime, unit).await
            })
        });
        let [beside, second] = copies;
        let beside = beside.await.assured(MODEL_TASK_JOINS);
        let second = second.await.assured(MODEL_TASK_JOINS);
        taking_over.await.assured(MODEL_TASK_JOINS);
        let last = copied_branches(&runtime, Unit::SINGLE).await;
        for first in [beside, last] {
            for key in [&gamma, &beta] {
                assert!(
                    first.contains(key) || second.contains(key),
                    "neither copy of the paused domain holds the key"
                );
            }
        }

        install_test_domain_status(&runtime, &domain, DomainStatus::Running);
        runtime.claim_moved_keys(&current, &clock).await;
        for (service, holds) in [(former, false), (current, true)] {
            let guard = service.owner.lock().await;
            let owner = guard.as_ref().assured(OWNED);
            for key in [&gamma, &beta] {
                assert_eq!(
                    owner.registry.contains_key(key),
                    holds,
                    "a key ends in its new partition alone"
                );
            }
        }
        // Tasks of the runtime announce what the partitions stored. They end with the model.
        runtime.inner.state_replication_tasks.close();
        runtime.inner.state_replication_tasks.wait().await;
    });
}

/// Explores `takeover` around a pause. The takeover and the copies draw how late they begin, which a
/// depth-first search cannot follow. A takeover that always began at once would be ahead of the
/// second partition's copy in every schedule, and no key could miss that copy.
fn explore_keys_moving_around_a_pause(takeover: Takeover) {
    const SCHEDULES: usize = 1_000;
    const PCT_DEPTH: usize = 3;

    check_random(
        move || keys_moving_around_a_pause_are_in_a_copy(takeover),
        SCHEDULES,
    );
    check_pct(
        move || keys_moving_around_a_pause_are_in_a_copy(takeover),
        SCHEDULES,
        PCT_DEPTH,
    );
}

#[test]
fn shuttle_a_key_taken_over_around_a_pause_is_in_one_of_the_two_copies() {
    explore_keys_moving_around_a_pause(Takeover::Maintenance);
}

#[test]
fn shuttle_a_key_demanded_around_a_pause_is_in_one_of_the_two_copies() {
    explore_keys_moving_around_a_pause(Takeover::Demand);
}

/// A branch moves from partition 2 to partition 0 when four partitions become six. The follower
/// receives the new table before the former owner removes the branch. Every scan of its published
/// views must still find the branch, including a scan interrupted between the two publications.
#[test]
fn shuttle_a_view_scan_never_loses_a_branch_between_ordered_publications() {
    let from = partitions(4);
    let to = partitions(6);
    let key = (0..10_000)
        .map(|index| tenant(&format!("moving-{index}")))
        .find(|key| {
            from.unit_of(key.partition_seed()) == Unit::partition(2)
                && to.unit_of(key.partition_seed()) == Unit::partition(0)
        })
        .assured("the model has a branch that moves to a lower-numbered partition");
    check_interleavings(move || {
        let key = key.clone();
        shuttle::future::block_on(async move {
            let runtime = Runtime::default();
            let domain = domain("default");
            let parametrizer = named::<ParametrizerName>("by_tenant");
            let owner = named("node-1");
            let views = (0..6)
                .map(|number| {
                    runtime.install_test_branch_partition(
                        &domain,
                        &parametrizer,
                        Unit::partition(number),
                        owner.clone(),
                        if number == 2 {
                            vec![(key.clone(), 1)]
                        } else {
                            Vec::new()
                        },
                    )
                })
                .collect::<Vec<_>>();
            let views = Arc::new(views);
            let publishing = {
                let views = views.clone();
                let key = key.clone();
                nervix_primitives::task::spawn(async move {
                    views[0].publish(2, [(key.clone(), 1, BranchDecisionKind::Create)]);
                    nervix_primitives::task::yield_now().await;
                    views[2].publish(2, [(key, 1, BranchDecisionKind::Remove)]);
                })
            };
            let reading = {
                let runtime = runtime.clone();
                let domain = domain.clone();
                let parametrizer = parametrizer.clone();
                let key = key.clone();
                nervix_primitives::task::spawn(async move {
                    let transition = UnitPartitionTransition {
                        parametrizer: parametrizer.clone(),
                        epoch: PartitionEpochNumber::FIRST,
                        current: RelayPartitioning::of_partitions(to),
                        previous: RelayPartitioning::of_partitions(from),
                        unit: Unit::partition(2),
                    };
                    assert_eq!(
                        runtime.branch_partition_views_hold_key(
                            &domain,
                            &parametrizer,
                            &transition,
                            &key,
                        ),
                        Some(true),
                        "the follower still holds the branch through both publications"
                    );
                })
            };
            publishing.await.assured(MODEL_TASK_JOINS);
            reading.await.assured(MODEL_TASK_JOINS);
        });
    });
}
