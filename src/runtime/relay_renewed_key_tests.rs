//! What a materialized relay unit does with the row of a key that both partitions of a grown topic
//! name.
//!
//! An external topic that got more partitions can still hold older records of a key whose newer
//! ones go to another partition. Such a record begins the key anew in its former partition, or keeps
//! it there and has the other partition begin it anew. The row from before belongs to the partition
//! that kept the branch.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the former partition's unit from the moment both partitions name the key
//!   until the older record has written its row, until nobody can take the row that moved over any
//!   more, or until the unit is taken from its node.
//! - **Depends on.** The holding unit of the relay state task tests and the tables of the
//!   parametrizer's partitions.
//! - **Must not know.** How a partition takes a key over, or how a row travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::{
    partition_key_handover::{EndedHandover, HandoverEnd},
    units_taken_away::{NamedUnits, TAKEN_AWAY_REFUSAL},
    *,
};
use crate::runtime_schema::RuntimeRecordMetadata;

/// How long the tests wait for a unit that has nothing left to wait for.
const BUDGET: Duration = Duration::from_secs(30);

/// The former partition's unit of a relay whose parametrizer follows a topic that grew from four
/// partitions to eight. It still holds the row of `alpha` from before, of value 1.
struct FormerUnit {
    runtime: Runtime,
    holder: HolderFixture,
    /// `alpha` as an older record in the former external partition names it.
    alpha: BranchKey,
}

impl FormerUnit {
    /// Starts the unit once both partitions have named `alpha`, whose former branch goes on as
    /// `branch` says.
    async fn start(branch: FormerBranch) -> Self {
        let runtime = Runtime::default();
        let prepared = prepare_inherited_holder(&runtime, &[("alpha", branch)]).await;
        Self {
            holder: HolderFixture::start(&runtime, prepared),
            alpha: inherited_tenant("alpha"),
            runtime,
        }
    }

    /// An older record of `alpha`, of value 2.
    fn older_record(&self, acks: AckSet) -> RelayRecordBatch {
        RelayRecordBatch::single(
            self.holder.schema.clone(),
            Some(self.alpha.clone()),
            relay_row(2, 2),
            acks,
        )
        .assured("the row builds")
    }

    /// Hands the unit an older record.
    async fn hand_older_record(&self) {
        self.holder
            .input
            .broadcast(self.older_record(AckSet::empty()))
            .await
            .assured("the state task takes the row");
    }

    fn unit(&self) -> DomainNodeUnitRef {
        let subject = &self.holder.subject;
        DomainNodeUnitRef::new(subject.entity.in_domain(&subject.domain), subject.holder)
    }

    /// Hands the unit an older record, which the unit parks until it knows where the row of `alpha`
    /// lies. Returns what the record's source learns of it.
    async fn park_older_record(&self) -> AckCompletion {
        let (acks, completion) = AckSet::root();
        let record = self.older_record(acks);
        hand_in(&self.runtime, &self.unit(), &self.holder.input, record).await;
        completion
    }

    /// Has a swap run that ends the unit because the cluster took it from this node, until the
    /// answer is dropped.
    fn take_away(&self) -> NamedUnits {
        self.runtime
            .inner
            .units_taken_away
            .name(BTreeSet::from([self.unit()]))
    }

    /// Reports `progress` to the unit, as one of its claim tasks does.
    async fn report(&self, progress: RowClaimProgress) {
        self.holder
            .task
            .commands
            .send(RelayStateCommand::PartitionClaim(progress))
            .await
            .assured("the state task takes the report");
    }

    /// Tells the unit what the lookup of `alpha` finds: this unit alone holds a row of it. No other
    /// unit runs here to answer one.
    async fn locate(&self) {
        self.report(RowClaimProgress::Located {
            key: self.alpha.clone(),
            result: Ok(Some(LocatedKey::only_in(self.holder.subject.holder))),
        })
        .await;
    }

    /// Asks the unit to release the row, as the claimant does.
    async fn release(&self) -> PartitionClaimOutcome {
        timeout(
            BUDGET,
            self.runtime.release_materialized_row(
                &self.holder.task.commands,
                &self.holder.subject,
                &Some(self.alpha.clone()),
            ),
        )
        .await
        .assured("the unit answers a release")
        .assured("a unit in the claimant's epoch answers what it holds")
    }

    /// Takes the row from the unit, as the claimant does, and returns its value.
    async fn claim_row(&self) -> Option<RuntimeValue> {
        let released = self.release().await;
        let PartitionClaimOutcome::Released {
            key: ReleasedKey::Row(row),
            ..
        } = released
        else {
            panic!("the claimant gets the row its partition took over, found {released:?}");
        };
        let executor = &self.runtime.inner.executor;
        let section = executor
            .charge_owned(nervix_execution::DataKind::Quiesce, row.batch)
            .await
            .assured("an idle node has room for one row");
        let batch = RuntimeRecordBatch::decode_arrow_snapshot_section(
            executor,
            self.holder.schema.arrow_schema(),
            section,
        )
        .await
        .assured("the row has the relay's schema");
        let row = RuntimeRow::new(
            Arc::new(batch),
            0,
            RuntimeRecordMetadata::from_remote(row.metadata),
        )
        .assured("a released row travels as one row");
        row.value("value").assured("the row has its schema")
    }

    /// Asks the unit to forget the row, as the claimant does once it stored what it took.
    async fn forget(&self) {
        self.holder.forget(&[&self.alpha]).await;
    }

    fn value(&self) -> Option<RuntimeValue> {
        value_of(&self.holder.read, &self.alpha)
    }

    /// The epoch of the record that shows where the row's branch goes on.
    fn epoch_of_row(&self) -> Option<PartitionEpochNumber> {
        let row = self.holder.read.record(&Some(self.alpha.clone()))?;
        let origin = row.branch.as_ref()?.inherited_origin()?;
        Some(origin.epoch)
    }

    /// Waits until the unit's row has the value of the older record.
    async fn until_the_older_record_is_written(&self) {
        // A newer row of a branch that already holds one announces nothing, so the test reads it.
        timeout(BUDGET, async {
            while self.value() != Some(RuntimeValue::I64(2)) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .assured("the older record writes its row");
    }

    async fn stop(self) {
        self.holder
            .task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .assured("the state task stops");
    }
}

/// The claimant's partition took the key over, and then an older record began it anew here. The
/// record waits until the claimant has the row that moved, and then writes a row of its own.
#[nervix_primitives::test]
async fn a_moved_row_reaches_its_claimant_as_it_was_although_an_older_record_began_the_key_anew() {
    let former = FormerUnit::start(FormerBranch::TakenOverAndBegunAnew).await;
    former.hand_older_record().await;
    former.locate().await;
    assert_eq!(
        former.claim_row().await,
        Some(RuntimeValue::I64(1)),
        "the claimant gets the row its partition took over"
    );
    former.forget().await;
    former.until_the_older_record_is_written().await;
    former.stop().await;
}

/// The claimant's partition took the key over, and its branch has ended there before an older record
/// began the key anew here. No unit takes the row over any more, so the record waits for none.
#[nervix_primitives::test]
async fn an_older_record_waits_for_no_claimant_whose_branch_has_ended() {
    let former = FormerUnit::start(FormerBranch::EndedAndBegunAnew).await;
    former.hand_older_record().await;
    former.locate().await;
    former.until_the_older_record_is_written().await;
    assert_eq!(
        former.epoch_of_row(),
        Some(former.holder.subject.epoch),
        "the row is the one of the branch that the older record began here"
    );
    former.stop().await;
}

/// Every node stops at once, and one that has to help move the row left before it did. The older
/// record goes back to its source, whether the unit still looked for the row or waited for its
/// claimant. The row that moved stays in the unit as it was, so its claimant can take it after the
/// restart.
#[nervix_primitives::test]
async fn an_older_record_is_refused_and_the_moved_row_stays_once_a_node_it_needs_is_lost() {
    let former = FormerUnit::start(FormerBranch::TakenOverAndBegunAnew).await;

    let looked_for = former.park_older_record().await;
    let lost = Report::new(PartitionClaimError::OwnerLost {
        entity: former.holder.subject.entity.clone(),
    });
    former
        .report(RowClaimProgress::Located {
            key: former.alpha.clone(),
            result: Err(lost),
        })
        .await;
    assert_refused(looked_for, LOST_OWNER_REFUSAL).await;

    let handed_over = former.park_older_record().await;
    former.locate().await;
    former
        .report(RowClaimProgress::HandedOver(EndedHandover {
            key: former.alpha.clone(),
            end: HandoverEnd::Abandoned,
        }))
        .await;
    assert_refused(handed_over, LOST_OWNER_REFUSAL).await;

    assert_eq!(former.claim_row().await, Some(RuntimeValue::I64(1)));
    former.stop().await;
}

/// The cluster took the unit from this node, which has yet to end it. The claimant asks the unit's
/// next owner to forget the row, so this unit never hears that it can. An older record goes back to
/// its source, whether it waited already or arrives only now, and leaves the row that moved as it
/// was.
#[nervix_primitives::test]
async fn an_older_record_is_refused_while_a_swap_ends_its_unit_that_was_taken_away() {
    let former = FormerUnit::start(FormerBranch::TakenOverAndBegunAnew).await;
    let waiting = former.park_older_record().await;
    former.locate().await;
    // The unit answers this only once it knows where the row lies, so the record waits by then.
    assert_eq!(former.claim_row().await, Some(RuntimeValue::I64(1)));
    let _taken_away = former.take_away();
    assert_refused(waiting, TAKEN_AWAY_REFUSAL).await;

    let arrived_later = former.park_older_record().await;
    former.locate().await;
    assert_refused(arrived_later, TAKEN_AWAY_REFUSAL).await;
    assert_eq!(former.value(), Some(RuntimeValue::I64(1)));
    former.stop().await;
}

/// An older record kept the key here before the claimant's partition placed a newer one, which
/// therefore began the key anew there. The row stays, whatever the claimant asks.
#[nervix_primitives::test]
async fn a_row_its_own_partition_keeps_is_released_to_no_claimant() {
    let former = FormerUnit::start(FormerBranch::Kept).await;
    let released = former.release().await;
    assert!(
        matches!(released, PartitionClaimOutcome::NotHeld),
        "the row belongs to the branch that goes on here, found {released:?}"
    );
    former.forget().await;
    assert_eq!(
        former.value(),
        Some(RuntimeValue::I64(1)),
        "nobody else has the row"
    );
    assert_eq!(
        former.epoch_of_row(),
        Some(former.holder.subject.epoch),
        "a reader finds the row of a branch that goes on in the current epoch"
    );
    former.hand_older_record().await;
    former.until_the_older_record_is_written().await;
    former.stop().await;
}

/// A timer row carrying the pre-growth origin can write to a materialized relay in the former
/// partition after the topic grew. The row updates the branch, and the unit keeps listing it for a
/// claimant instead of confirming it here.
#[nervix_primitives::test]
async fn an_earlier_epoch_row_runs_in_the_former_materialized_unit_without_confirming_the_key() {
    let former = FormerUnit::start(FormerBranch::Pending).await;
    let earlier = inherited_tenant_key("alpha", 1, PartitionEpochNumber::FIRST);
    let batch = RelayRecordBatch::single(
        former.holder.schema.clone(),
        Some(earlier.clone()),
        relay_row(2, 2),
        AckSet::empty(),
    )
    .assured("the row builds");
    hand_in(&former.runtime, &former.unit(), &former.holder.input, batch).await;
    former
        .report(RowClaimProgress::Located {
            key: earlier.clone(),
            result: Ok(Some(LocatedKey::only_in(former.holder.subject.holder))),
        })
        .await;
    former.until_the_older_record_is_written().await;

    let holdings = former
        .runtime
        .unit_holdings(&former.unit())
        .expect("the holding unit publishes its holdings");
    assert_eq!(
        holdings.misplaced.len(),
        1,
        "an earlier-epoch row must leave the materialized row listed for claimants"
    );
    assert_eq!(
        former.claim_row().await,
        Some(RuntimeValue::I64(2)),
        "the claimant receives the updated row"
    );
    former.stop().await;
}

/// Once a current-epoch record has updated a materialized row in its partition, a late timer row
/// from an earlier epoch with a newer timestamp may still write its value, but must not downgrade
/// the stored key's origin back to the earlier epoch.
#[nervix_primitives::test]
async fn an_earlier_epoch_row_does_not_downgrade_a_materialized_rows_current_epoch_origin() {
    let former = FormerUnit::start(FormerBranch::Kept).await;
    former.hand_older_record().await;
    former.locate().await;
    former.until_the_older_record_is_written().await;
    assert_eq!(former.epoch_of_row(), Some(former.holder.subject.epoch));

    let earlier = inherited_tenant_key("alpha", 1, PartitionEpochNumber::FIRST);
    let late = RelayRecordBatch::single(
        former.holder.schema.clone(),
        Some(earlier),
        relay_row(3, 3),
        AckSet::empty(),
    )
    .assured("the row builds");
    former
        .holder
        .input
        .broadcast(late)
        .await
        .assured("the state task takes the late earlier-epoch row");
    timeout(BUDGET, async {
        while former.value() != Some(RuntimeValue::I64(3)) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the late row writes its value");
    assert_eq!(
        former.epoch_of_row(),
        Some(former.holder.subject.epoch),
        "a late earlier-epoch row must not replace a current-epoch origin on the materialized row"
    );
    former.stop().await;
}

/// Across two topic growths a third partition can begin a fresh branch while the first partition
/// still holds the materialized row that belongs to the second partition. Neither a release nor a
/// forget from the third partition may take or delete that row, and the first partition keeps it
/// listed in its holdings so the second partition can still claim it.
#[nervix_primitives::test]
async fn a_third_partition_cannot_take_or_forget_a_row_that_belongs_to_the_second_partition() {
    use nervix_interconnect::{PartitionTransitionAnswer, PartitionTransitionRequest};

    const THIRD: Unit = Unit::partition(7);
    let former = FormerUnit::start(FormerBranch::TakenOver).await;
    let epoch = former.holder.subject.epoch;
    let begun_anew = EpochLifetimes::of(epoch).first();
    let third_table = former.runtime.install_test_branch_partition_of_epoch(
        &former.holder.subject.domain,
        &named("by_tenant"),
        THIRD,
        epoch,
        named("node-1"),
    );
    third_table.replace(1, [(inherited_tenant_key("alpha", 7, epoch), begun_anew)]);

    let third_subject = PartitionClaimSubject {
        claimant: THIRD,
        ..former.holder.subject.clone()
    };

    let release = timeout(
        BUDGET,
        former.runtime.release_materialized_row(
            &former.holder.task.commands,
            &third_subject,
            &Some(former.alpha.clone()),
        ),
    )
    .await
    .assured("the unit answers a release")
    .assured("a unit in the claimant's epoch answers what it holds");
    assert_eq!(
        release,
        PartitionClaimOutcome::NotHeld,
        "the row belongs to the second partition, not the third"
    );

    let stored = timeout(
        BUDGET,
        ask_holder(&former.holder.task.commands, &third_subject, |reply| {
            RelayStateCommand::PartitionKey(RowHolderRequest {
                epoch: third_subject.epoch,
                claimant: third_subject.claimant,
                step: RowHolderStep::Forget {
                    keys: vec![PartitionCatalogKey::from(&former.alpha)],
                    confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
                    reply,
                },
            })
        }),
    )
    .await
    .assured("the holder answers a forget")
    .assured("the forget completes");
    assert!(
        timeout(BUDGET, stored.reached())
            .await
            .assured("no forget waits for a save without a state store"),
        "the forget confirms without deleting the second partition's row"
    );

    assert_eq!(
        former.value(),
        Some(RuntimeValue::I64(1)),
        "the third partition's forget must not delete the second partition's row"
    );
    let located = former
        .runtime
        .answer_partition_transition(PartitionTransitionRequest::Locate {
            subject: former.holder.subject.clone(),
            fingerprint: former.alpha.fingerprint(),
        })
        .await
        .assured("the holder still answers locates");
    assert!(
        matches!(located, PartitionTransitionAnswer::Located(Some(_))),
        "the holder must keep the row listed in its holdings for the second partition, found \
         {located:?}"
    );

    assert_eq!(
        former.claim_row().await,
        Some(RuntimeValue::I64(1)),
        "the second partition still claims the row"
    );
    former.forget().await;
    former.stop().await;
}

/// Even when the first partition's local tables lagged and it released the row to a third
/// partition, the third partition's `released_copy_stays` check sees that the second partition's
/// table goes on with a branch from before the change and leaves the row with the holder.
#[nervix_primitives::test]
async fn a_third_partition_leaves_a_released_row_that_belongs_to_the_second_partition() {
    const THIRD: Unit = Unit::partition(7);
    let former = FormerUnit::start(FormerBranch::TakenOver).await;
    attach_loopback_cluster(&former.runtime, &named("node-1")).await;
    let epoch = former.holder.subject.epoch;
    let begun_anew = EpochLifetimes::of(epoch).first();
    let third_key = inherited_tenant_key("alpha", 7, epoch);
    let third_table = former.runtime.install_test_branch_partition_of_epoch(
        &former.holder.subject.domain,
        &named("by_tenant"),
        THIRD,
        epoch,
        named("node-1"),
    );
    third_table.replace(1, [(third_key.clone(), begun_anew)]);

    let inherited = |count: u16| {
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(
            std::num::NonZeroU16::new(count).assured("the fixture uses positive partition counts"),
        ))
    };
    let third_transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch,
        current: inherited(8),
        previous: inherited(4),
        holding: BTreeSet::new(),
        unit: THIRD,
    };
    let third_subject = PartitionClaimSubject {
        claimant: THIRD,
        ..former.holder.subject.clone()
    };
    let stays = former
        .runtime
        .released_copy_stays(
            &third_subject,
            &third_transition,
            &third_key,
            crate::runtime::parametrizer_partition::copy_home::HeldCopy::Former,
        )
        .await
        .assured("all partition tables are reachable");
    assert!(
        stays,
        "a row belonging to the second partition must stay with the holder"
    );
    former.stop().await;
}
