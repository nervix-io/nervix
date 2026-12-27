//! What the processor units of a key's former and new partition do with its branch when records of
//! the key arrive in both.
//!
//! An external topic that got more partitions can still hold older records of a key whose newer
//! ones go to another partition. The partition that places a record of the key first keeps its
//! branch, and the other one begins the key anew. The state of the kept branch may still lie in the
//! former partition's unit then.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the former partition's unit from the moment its partition names the key
//!   anew until the claimant has the branch that moved, or that branch ended, and the older record
//!   has run, until nobody can take the branch over any more, or until the unit is taken from its
//!   node; and of the claimant's unit whose own partition began the key anew.
//! - **Depends on.** The repartitioned unit of the claim settlement tests and the tables of the
//!   parametrizer's partitions.
//! - **Must not know.** How a partition takes a key over, or how state travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    BranchDecisionKind, PartitionCatalogKey, PartitionClaimSubject, PartitionTransitionAnswer,
    PartitionTransitionRequest, ReleasedBranch, ReleasedKey,
};
use nervix_primitives::sync::oneshot;

use super::*;
use crate::runtime::{
    parametrizer_partition::TestBranchPartition,
    partition_key_handover::{EndedHandover, HandoverEnd},
    state_replication::HeldBy,
    test_fixtures::{
        attach_loopback_cluster, inherited_tenant_key, scheduled_unit_without_reads,
        test_repartitioning_revision,
    },
    units_taken_away::{NamedUnits, TAKEN_AWAY_REFUSAL},
};

/// The lifetime of the branch the claimant's partition took over.
const MOVED: u64 = 4;

impl RepartitionedUnit {
    /// Has the unit's parametrizer follow a topic that grew from four partitions to eight. Every
    /// unit of the processor and every partition is placed on this node.
    async fn follow_grown_topic(&mut self) {
        self.inherit_partitions();
        self.fixture.divide_relays_by(self.transition.current);
        attach_loopback_cluster(&self.runtime, &named("node-1")).await;

        let inherited = ResolvedParametrizerPartitions::Inherited;
        let epoch = ParametrizerPartitionEpoch::changed(
            None,
            inherited(FORMER_PARTITIONS),
            inherited(PARTITIONS),
        );
        let mut revision = test_repartitioning_revision(&self.domain, &epoch, []);
        place_test_units(
            &mut revision,
            &self.fixture.template.owner.node,
            Self::partitions(),
            &named("node-1"),
        );
        install_test_domain_revision(
            &self.runtime,
            &self.domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        self.fixture.template.parametrizer = Some(self.transition.parametrizer.clone());
    }

    /// The units of the parametrizer's partitions.
    fn partitions() -> impl Iterator<Item = Unit> {
        (0..u32::from(PARTITIONS.get())).map(Unit::partition)
    }

    /// Installs the table of the partition `unit`, which names `branches` with their lifetimes.
    fn install_partition(
        &self,
        unit: Unit,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) -> TestBranchPartition {
        let partition = self.runtime.install_test_branch_partition_of_epoch(
            &self.domain,
            &self.transition.parametrizer,
            unit,
            self.transition.epoch,
            named("node-1"),
        );
        partition.replace(1, branches);
        partition
    }

    /// Names this node the owner of the unit's checkpoints, as a schedule does for the node that
    /// runs the unit. A release then describes what the branch it gives away remembered.
    fn own_checkpoints(&self) {
        let node = named::<ClusterNodeName>("node-1");
        let owner = &self.fixture.template.owner;
        self.runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(owner.node.clone().in_domain(&self.domain), owner.unit),
            ScheduledStateAssignment {
                identity: ScheduledStateIdentity {
                    schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: None,
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(node.clone()),
                    executors: BTreeSet::from([node]),
                    replicas: BTreeSet::new(),
                }),
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            },
        );
    }
}

/// The former partition's unit of a parametrizer that follows a topic which grew from four
/// partitions to eight. It still runs the branch of `beta`, whose window holds one row of latency
/// 10. The claimant's partition took that branch over, and its unit has yet to ask for the state.
struct FormerUnit {
    unit: RepartitionedUnit,
    /// The former partition, which this node owns.
    former: TestBranchPartition,
    /// The claimant's partition, which goes on with the branch.
    claimants: TestBranchPartition,
    /// `beta` as an older record in the former external partition names it.
    beta: BranchKey,
    input: RelayBroadcast<RelayRecordBatch>,
    processor: RunningProcessor,
}

impl FormerUnit {
    async fn start() -> Self {
        let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
        unit.follow_grown_topic().await;
        let epoch = unit.transition.epoch;
        for other in RepartitionedUnit::partitions() {
            if other != HOLDER && other != CLAIMANT {
                unit.install_partition(other, None);
            }
        }
        let moved = inherited_tenant_key("beta", 5, epoch);
        let claimants = unit.install_partition(CLAIMANT, [(moved, MOVED)]);
        let former = unit.runtime.install_test_owned_branch_partition_of_epoch(
            &unit.domain,
            &unit.transition.parametrizer,
            HOLDER,
            epoch,
            named("node-1"),
        );
        former.replace(0, []);

        unit.own_checkpoints();
        let held = OpenBranch {
            key: Some(inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST)),
            incarnation: MOVED,
            latency: 10,
        };
        unit.fixture
            .store_checkpoints(&unit.runtime, &unit.domain, 5, &[held])
            .await;
        let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let processor = unit.start(&input).await;
        let beta = inherited_tenant_key("beta", 1, epoch);
        processor
            .until_it_runs(&[(Some(beta.clone()), MOVED)])
            .await;
        Self {
            unit,
            former,
            claimants,
            beta,
            input,
            processor,
        }
    }

    /// Places an older record of `beta` in the former partition, which gave the key away and
    /// therefore begins it anew. Returns the lifetime it begins.
    async fn place_older_record(&self) -> u64 {
        let renewed = self
            .former
            .place(&self.beta, Timestamp::from_unix_nanos(2_000))
            .await;
        assert_ne!(renewed, MOVED, "the older record begins another branch");
        renewed
    }

    /// Lets the branch of another key of the former partition end, and waits until the unit has
    /// compared its branches with the table. A unit does that whenever a key left its partition.
    async fn another_key_leaves(&self) {
        let another = inherited_tenant_key("gamma", 1, self.unit.transition.epoch);
        let lifetime = self
            .former
            .place(&another, Timestamp::from_unix_nanos(3_000))
            .await;
        let left = lifetime
            .checked_add(1)
            .expect("the partition decided a few branches only");
        self.former
            .publish(left, [(another, lifetime, BranchDecisionKind::Remove)]);
        // The unit looks at a changed table before it takes a command.
        self.processor
            .checkpoint()
            .await
            .expect("the processor checkpoints its branches");
    }

    /// Hands the unit the placed record, as a row of `latency`. The unit parks it until it knows
    /// where the record's key lies.
    async fn park_older_record(&self, latency: i64) -> AckCompletion {
        let done = self.unit.send(&self.input, &self.beta, latency).await;
        // A checkpoint takes every queued input before it answers.
        self.processor
            .checkpoint()
            .await
            .expect("the processor checkpoints its branches");
        done
    }

    /// Hands the unit the placed record, as a row of `latency`, and tells it what the lookup of its
    /// key finds: this unit alone has a branch of it.
    async fn hand_older_record(&self, latency: i64) -> AckCompletion {
        let done = self.park_older_record(latency).await;
        report(
            &self.processor,
            ClaimProgress::Located {
                key: self.beta.clone(),
                result: Ok(Some(LocatedKey::only_in(HOLDER))),
                offer: None,
            },
        )
        .await;
        done
    }

    /// Has a swap run that ends the unit because the cluster took it from this node, until the
    /// answer is dropped.
    fn take_away(&self) -> NamedUnits {
        let NodeUnitRef { node, unit } = &self.unit.fixture.template.owner;
        let unit = DomainNodeUnitRef::new(node.in_domain(&self.unit.domain), *unit);
        self.unit
            .runtime
            .inner
            .units_taken_away
            .name(BTreeSet::from([unit]))
    }

    /// Takes the moved branch from the unit, as the claimant does. The unit must still have it.
    async fn claim_moved_branch(&self) {
        let released = self
            .unit
            .answer_claimant(&self.processor, &self.beta, |reply| HolderStep::Release {
                time: PartitionReleaseTime::WorkFinished,
                reply,
            })
            .await;
        let Ok(PartitionClaimOutcome::Released {
            key: ReleasedKey::Branch(moved),
            ..
        }) = &released
        else {
            panic!("the claimant gets the branch its partition took over, found {released:?}");
        };
        assert_eq!(moved.incarnation, MOVED);
        assert!(
            !moved.checkpoints.is_empty(),
            "the claimant gets what the branch remembered"
        );
        let forgotten = self
            .unit
            .answer_claimant(&self.processor, &self.beta, |reply| HolderStep::Forget {
                confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
                reply,
            })
            .await;
        let stored = forgotten.assured("the unit forgets the branch it gave away");
        let (response, confirmed) = oneshot::channel();
        self.processor
            .commands
            .send(ProcessorNodeCommand::PartitionForgetReplicated {
                epoch: self.unit.transition.epoch,
                revision: stored.revision(),
                held: HeldBy::Nobody,
                response,
            })
            .await
            .assured("the holder still runs");
        assert!(
            confirmed.await.assured("the holder still runs"),
            "a node without replicas confirms its forget"
        );
    }

    /// Waits until the window the older record began, in the lifetime `renewed`, holds `latencies`.
    async fn until_renewed_window_holds(&self, renewed: u64, latencies: &[i64]) {
        let expected = Some(latencies.to_vec());
        let branch = Some(self.beta.clone());
        timeout(WAIT, async {
            loop {
                let published = self
                    .unit
                    .fixture
                    .published_latencies(&self.unit.runtime, &self.unit.domain, &branch, renewed)
                    .await;
                if published == expected {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the older record runs in the branch it began");
    }
}

/// The former partition names the key anew before the older record has reached the unit. The branch
/// that moved stays until its claimant has it, although the unit compares its branches with its
/// partition's table meanwhile.
#[nervix_primitives::test]
async fn a_moved_branch_waits_for_its_claimant_once_its_former_partition_names_the_key_anew() {
    let former = FormerUnit::start().await;
    former.place_older_record().await;
    former.another_key_leaves().await;
    former.claim_moved_branch().await;
    former.processor.stop().await;
}

/// The older record reaches the unit before the claimant asks for the branch that moved. It waits
/// until the claimant has that branch, and then runs in the one it began.
#[nervix_primitives::test]
async fn an_older_record_runs_in_its_own_branch_once_the_claimant_has_the_moved_one() {
    let former = FormerUnit::start().await;
    let renewed = former.place_older_record().await;
    let done = former.hand_older_record(20).await;
    former.claim_moved_branch().await;
    former.until_renewed_window_holds(renewed, &[20]).await;
    drop(done);
    former.processor.stop().await;
}

/// The branch that moved ends before the claimant has it, because it expired in its partition. No
/// partition goes on with it any more, so the older record waits for nothing and runs in the branch
/// it began.
#[nervix_primitives::test]
async fn an_older_record_waits_no_longer_once_the_branch_that_moved_ended() {
    let former = FormerUnit::start().await;
    let renewed = former.place_older_record().await;
    let done = former.hand_older_record(20).await;
    let moved = inherited_tenant_key("beta", 5, former.unit.transition.epoch);
    former
        .claimants
        .publish(2, [(moved, MOVED, BranchDecisionKind::Remove)]);
    former.until_renewed_window_holds(renewed, &[20]).await;
    drop(done);
    former.processor.stop().await;
}

/// Every node stops at once, and one that has to help move the key left before it did. The older
/// record goes back to its source, whether the unit still looked for the key or waited for its
/// claimant, and no longer holds up the unit's node. The branch that moved stays in the unit, so its
/// claimant can take it after the restart.
#[nervix_primitives::test]
async fn an_older_record_is_refused_and_the_moved_branch_stays_once_a_node_it_needs_is_lost() {
    let former = FormerUnit::start().await;
    former.place_older_record().await;
    let work = former.unit.runtime.unit_quiesce_counters(
        &former.unit.domain,
        former.unit.fixture.template.owner.clone(),
    );

    let looked_for = former.park_older_record(20).await;
    assert_ne!(work.outstanding_work(), 0);
    let lost = Report::new(PartitionClaimError::OwnerLost {
        entity: former.unit.fixture.template.owner.node.clone(),
    });
    let unlocated = ClaimProgress::Located {
        key: former.beta.clone(),
        result: Err(lost),
        offer: None,
    };
    report(&former.processor, unlocated).await;
    assert_refused(looked_for, LOST_OWNER_REFUSAL).await;
    assert_eq!(work.outstanding_work(), 0);

    let handed_over = former.hand_older_record(30).await;
    let abandoned = ClaimProgress::HandedOver(EndedHandover {
        key: former.beta.clone(),
        end: HandoverEnd::Abandoned,
    });
    report(&former.processor, abandoned).await;
    assert_refused(handed_over, LOST_OWNER_REFUSAL).await;
    assert_eq!(work.outstanding_work(), 0);

    former.claim_moved_branch().await;
    former.processor.stop().await;
}

/// The cluster took the unit from this node, which has yet to end it. The claimant asks the unit's
/// next owner to forget the branch, so this unit never hears that it can. An older record goes back
/// to its source, whether it waited already or arrives only now, and no longer holds up the end of
/// the unit. The branch that moved stays in the unit until then.
#[nervix_primitives::test]
async fn an_older_record_is_refused_while_a_swap_ends_its_unit_that_was_taken_away() {
    let former = FormerUnit::start().await;
    former.place_older_record().await;
    let work = former.unit.runtime.unit_quiesce_counters(
        &former.unit.domain,
        former.unit.fixture.template.owner.clone(),
    );

    let waiting = former.hand_older_record(20).await;
    // The unit answers this only once it knows where the key lies, so the record waits by then.
    former
        .processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    assert_ne!(work.outstanding_work(), 0);
    let _taken_away = former.take_away();
    assert_refused(waiting, TAKEN_AWAY_REFUSAL).await;
    assert_eq!(work.outstanding_work(), 0);

    let arrived_later = former.hand_older_record(30).await;
    assert_refused(arrived_later, TAKEN_AWAY_REFUSAL).await;
    assert_eq!(work.outstanding_work(), 0);

    former.claim_moved_branch().await;
    former.processor.stop().await;
}

/// The claimant's partition began the key anew for a newer record, because the former partition had
/// already kept the branch for an older one. The former partition's unit may not know that yet and
/// releases its branch. The claimant leaves it there, and its record begins the branch its own
/// partition names.
#[nervix_primitives::test]
async fn a_claimant_whose_partition_began_the_key_anew_takes_no_branch_of_the_former_one() {
    const BEGUN_ANEW: u64 = 9;
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    unit.follow_grown_topic().await;
    let epoch = unit.transition.epoch;
    let beta = inherited_tenant_key("beta", 5, epoch);
    for partition in RepartitionedUnit::partitions() {
        let named_here = if partition == CLAIMANT {
            Some((beta.clone(), BEGUN_ANEW))
        } else if partition == HOLDER {
            Some((inherited_tenant_key("beta", 1, epoch), MOVED))
        } else {
            None
        };
        unit.install_partition(partition, named_here);
    }
    let (commands, mut asked) = mpsc::channel(4);
    let holder = NodeUnitRef::new(unit.fixture.template.owner.node.clone(), HOLDER);
    let task = nervix_primitives::task::spawn(async {});
    unit.runtime
        .inner
        .executions
        .get_mut(&unit.domain)
        .expect("the unit's domain runs")
        .node_tasks
        .insert(holder, scheduled_unit_without_reads(commands, task));

    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    assert!(
        claims.admit(&beta, 20).is_none(),
        "the record waits until the unit knows where its key lies"
    );
    let located = claims.progress(ClaimProgress::Located {
        key: beta.clone(),
        result: Ok(Some(LocatedKey::only_in(HOLDER))),
        offer: None,
    });
    assert!(located.released.is_empty() && located.install.is_none());
    let request = timeout(WAIT, asked.recv())
        .await
        .expect("the claimant asks the unit that still has the key");
    let Some(ProcessorNodeCommand::PartitionKey(HolderKeyRequest {
        step: HolderStep::Release { reply, .. },
        ..
    })) = request
    else {
        panic!("a claim begins with a release");
    };
    reply.answer(Ok(PartitionClaimOutcome::Released {
        key: ReleasedKey::Branch(ReleasedBranch {
            incarnation: MOVED,
            last_activity: Timestamp::from_unix_nanos(1_000),
            checkpoints: Vec::new(),
        }),
        start: holder_start(1),
    }));

    let claimed = timeout(WAIT, async {
        loop {
            let Some(ProcessorNodeCommand::PartitionClaim(progress)) = claims.reports.recv().await
            else {
                panic!("the unit's claim tasks report their progress");
            };
            if matches!(progress, ClaimProgress::Claimed { .. }) {
                return progress;
            }
        }
    })
    .await
    .expect("the claim ends once its holder answered");
    let outcome = claims.progress(claimed);
    assert!(
        outcome.install.is_none(),
        "the branch of the former partition stays there"
    );
    assert_eq!(
        latencies_of(&outcome.released),
        vec![20],
        "the record goes on to the branch that the claimant's partition began"
    );
    drop(claims);
    assert!(
        timeout(Duration::from_millis(100), asked.recv())
            .await
            .is_err(),
        "nobody asks the former partition's unit to forget its branch"
    );
}

/// A branch that still carries its pre-growth origin can emit a timer row into a downstream
/// processor unit after the topic grew. The row runs in the branch, and the unit keeps listing the
/// branch for a claimant instead of confirming it in the former partition.
#[nervix_primitives::test]
async fn an_earlier_epoch_row_runs_in_the_former_processor_unit_without_confirming_the_key() {
    let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    unit.follow_grown_topic().await;
    let epoch = unit.transition.epoch;
    for other in RepartitionedUnit::partitions() {
        if other != HOLDER {
            unit.install_partition(other, None);
        }
    }
    let former_key = inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST);
    let former = unit.runtime.install_test_owned_branch_partition_of_epoch(
        &unit.domain,
        &unit.transition.parametrizer,
        HOLDER,
        epoch,
        named("node-1"),
    );
    let incarnation = former
        .place(&former_key, Timestamp::from_unix_nanos(1_000))
        .await;

    unit.own_checkpoints();
    let held = OpenBranch {
        key: Some(former_key.clone()),
        incarnation,
        latency: 10,
    };
    unit.fixture
        .store_checkpoints(&unit.runtime, &unit.domain, 5, &[held])
        .await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit.start(&input).await;
    processor
        .until_it_runs(&[(Some(former_key.clone()), incarnation)])
        .await;

    let done = unit.send(&input, &former_key, 20).await;
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    report(
        &processor,
        ClaimProgress::Located {
            key: former_key.clone(),
            result: Ok(Some(LocatedKey::only_in(HOLDER))),
            offer: None,
        },
    )
    .await;
    assert_eq!(
        timeout(WAIT, done.wait())
            .await
            .expect("the earlier-epoch timer row runs in the branch"),
        crate::runtime_ack::AckOutcome::Ack,
        "the earlier-epoch timer row completes"
    );

    // The claimant's partition now takes beta over, and its processor unit claims the branch from
    // this unit. Because the earlier-epoch row did not confirm beta here, the unit still lists and
    // releases it.
    let current_key = inherited_tenant_key("beta", 5, epoch);
    unit.install_partition(CLAIMANT, [(current_key, incarnation)]);
    former.replace(2, []);
    let holding_unit = DomainNodeUnitRef::new(
        unit.fixture.template.owner.node.in_domain(&unit.domain),
        HOLDER,
    );
    let holdings = unit
        .runtime
        .unit_holdings(&holding_unit)
        .expect("the holding unit publishes its holdings");
    assert_eq!(
        holdings.misplaced.len(),
        1,
        "an earlier-epoch row must leave the branch listed for claimants"
    );
    let released = unit
        .answer_claimant(&processor, &former_key, |reply| HolderStep::Release {
            time: PartitionReleaseTime::WorkFinished,
            reply,
        })
        .await;
    assert!(
        matches!(
            &released,
            Ok(PartitionClaimOutcome::Released {
                key: ReleasedKey::Branch(branch),
                ..
            }) if branch.incarnation == incarnation
        ),
        "the unit still releases the branch to a claimant after an earlier-epoch row: {released:?}"
    );
    processor.stop().await;
}

/// Across two topic growths a third partition can begin a fresh branch while the first partition
/// still holds the branch that the second partition took over. Neither a release nor a forget from
/// the third partition may take or delete that branch, and the first partition keeps listing it so
/// the second partition can still claim it.
#[nervix_primitives::test]
async fn a_third_partition_cannot_take_or_forget_a_branch_that_belongs_to_the_second_partition() {
    const THIRD: Unit = Unit::partition(7);
    let former = FormerUnit::start().await;
    let epoch = former.unit.transition.epoch;
    let begun_anew = nervix_branches::EpochLifetimes::of(epoch).first();
    let third_key = inherited_tenant_key("beta", 7, epoch);
    former
        .unit
        .install_partition(THIRD, [(third_key, begun_anew)]);

    let holder_ref = NodeUnitRef::new(former.unit.fixture.template.owner.node.clone(), HOLDER);
    let dummy_task = nervix_primitives::task::spawn(async {});
    former
        .unit
        .runtime
        .inner
        .executions
        .get_mut(&former.unit.domain)
        .expect("the unit's domain runs")
        .node_tasks
        .insert(
            holder_ref,
            scheduled_unit_without_reads(former.processor.commands.clone(), dummy_task),
        );

    let third_subject = PartitionClaimSubject {
        domain: former.unit.domain.clone(),
        entity: former.unit.fixture.template.owner.node.clone(),
        epoch,
        holder: HOLDER,
        claimant: THIRD,
    };

    let release_answer = former
        .unit
        .runtime
        .answer_partition_transition(PartitionTransitionRequest::Release {
            subject: third_subject.clone(),
            key: BranchKey::to_remote_key(&Some(former.beta.clone())),
            time: PartitionReleaseTime::WorkFinished,
        })
        .await
        .expect("the holder answers the third partition's release");
    assert_eq!(
        release_answer,
        PartitionTransitionAnswer::Claim(PartitionClaimOutcome::NotHeld),
        "the branch belongs to the second partition, not the third"
    );

    let forget_answer = former
        .unit
        .runtime
        .answer_partition_transition(PartitionTransitionRequest::Forget {
            subject: third_subject.clone(),
            keys: vec![PartitionCatalogKey::from(&former.beta)],
            confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
        })
        .await
        .expect("the holder answers the third partition's forget");
    assert_eq!(forget_answer, PartitionTransitionAnswer::Forgotten);

    let located = former
        .unit
        .runtime
        .answer_partition_transition(PartitionTransitionRequest::Locate {
            subject: PartitionClaimSubject {
                claimant: CLAIMANT,
                ..third_subject
            },
            fingerprint: former.beta.fingerprint(),
        })
        .await
        .expect("the holder still answers locates");
    assert!(
        matches!(located, PartitionTransitionAnswer::Located(Some(_))),
        "the holder must keep the branch listed in its holdings for the second partition, found \
         {located:?}"
    );

    former.claim_moved_branch().await;
    former.processor.stop().await;
}

/// Even when the first partition's local tables lagged and it released the branch to a third
/// partition, the third partition's `copy_stays_with` check sees that the second partition's table
/// goes on with the branch, refuses to install it, starts its own fresh branch, and never asks the
/// first partition to forget it.
#[nervix_primitives::test]
async fn a_third_partition_takes_no_branch_belonging_to_the_second_when_the_holder_lags() {
    const SECOND: Unit = Unit::partition(5);
    const THIRD: Unit = Unit::partition(7);
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    unit.transition.unit = THIRD;
    unit.fixture.template.owner.unit = THIRD;
    unit.follow_grown_topic().await;
    let epoch = unit.transition.epoch;
    let begun_anew = nervix_branches::EpochLifetimes::of(epoch).first();
    let beta_third = inherited_tenant_key("beta", 7, epoch);
    let beta_second = inherited_tenant_key("beta", 5, epoch);
    for partition in RepartitionedUnit::partitions() {
        let named_here = if partition == THIRD {
            Some((beta_third.clone(), begun_anew))
        } else if partition == SECOND {
            Some((beta_second.clone(), MOVED))
        } else {
            None
        };
        unit.install_partition(partition, named_here);
    }

    let (commands, mut asked) = mpsc::channel(4);
    let holder = NodeUnitRef::new(unit.fixture.template.owner.node.clone(), HOLDER);
    let task = nervix_primitives::task::spawn(async {});
    unit.runtime
        .inner
        .executions
        .get_mut(&unit.domain)
        .expect("the unit's domain runs")
        .node_tasks
        .insert(holder, scheduled_unit_without_reads(commands, task));

    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    assert!(
        claims.admit(&beta_third, 20).is_none(),
        "the record waits until the unit knows where its key lies"
    );
    let located = claims.progress(ClaimProgress::Located {
        key: beta_third.clone(),
        result: Ok(Some(LocatedKey::only_in(HOLDER))),
        offer: None,
    });
    assert!(located.released.is_empty() && located.install.is_none());
    let request = timeout(WAIT, asked.recv())
        .await
        .expect("the claimant asks the holder");
    let Some(ProcessorNodeCommand::PartitionKey(HolderKeyRequest {
        step: HolderStep::Release { reply, .. },
        ..
    })) = request
    else {
        panic!("a claim begins with a release");
    };
    reply.answer(Ok(PartitionClaimOutcome::Released {
        key: ReleasedKey::Branch(ReleasedBranch {
            incarnation: MOVED,
            last_activity: Timestamp::from_unix_nanos(1_000),
            checkpoints: Vec::new(),
        }),
        start: holder_start(1),
    }));

    let claimed = timeout(WAIT, async {
        loop {
            let Some(ProcessorNodeCommand::PartitionClaim(progress)) = claims.reports.recv().await
            else {
                panic!("the unit's claim tasks report their progress");
            };
            if matches!(progress, ClaimProgress::Claimed { .. }) {
                return progress;
            }
        }
    })
    .await
    .expect("the claim ends once its holder answered");
    let outcome = claims.progress(claimed);
    assert!(
        outcome.install.is_none(),
        "the branch of the second partition must stay with the holder"
    );
    assert_eq!(
        latencies_of(&outcome.released),
        vec![20],
        "the record goes on to the third partition's fresh branch"
    );
    drop(claims);
    assert!(
        timeout(Duration::from_millis(100), asked.recv())
            .await
            .is_err(),
        "nobody asks the first partition to forget the second partition's branch"
    );
}
