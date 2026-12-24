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
//!   until the older record has written its row.
//! - **Depends on.** The holding unit of the relay state task tests and the tables of the
//!   parametrizer's partitions.
//! - **Must not know.** How a partition takes a key over, or how a row travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::runtime_schema::RuntimeRecordMetadata;

/// How long the tests wait for a unit that has nothing left to wait for.
const BUDGET: Duration = Duration::from_secs(30);

/// The lifetime of the branch whose row the unit holds.
const FORMER_LIFETIME: u64 = 1;

/// The former partition's unit of a relay whose parametrizer follows a topic that grew from four
/// partitions to eight. It still holds the row of `alpha` from before, of value 1.
struct FormerUnit {
    runtime: Runtime,
    holder: HolderFixture,
    /// `alpha` as an older record in the former external partition names it.
    alpha: BranchKey,
}

impl FormerUnit {
    /// Starts the unit once both partitions have named `alpha`: its own with the lifetime `here`,
    /// and the claimant's with the lifetime `there`.
    async fn start(here: u64, there: u64) -> Self {
        let runtime = Runtime::default();
        let held = inherited_tenant_key("alpha", 1, PartitionEpochNumber::FIRST);
        let prepared = prepare_inherited_holder(&runtime, &[&held], &[]).await;
        let subject = prepared.subject.clone();
        let mut lifetimes = BTreeMap::from([(subject.holder, here), (subject.claimant, there)]);
        for partition in 0..8 {
            let unit = Unit::partition(partition);
            let table = runtime.install_test_branch_partition_of_epoch(
                &subject.domain,
                &named("by_tenant"),
                unit,
                subject.epoch,
                named("node-1"),
            );
            let mut branches = Vec::new();
            if let Some(lifetime) = lifetimes.remove(&unit) {
                branches.push((
                    inherited_tenant_key("alpha", partition, subject.epoch),
                    lifetime,
                ));
            }
            table.replace(1, branches);
        }
        Self {
            holder: HolderFixture::start(&runtime, prepared),
            alpha: inherited_tenant_key("alpha", 1, subject.epoch),
            runtime,
        }
    }

    /// Hands the unit an older record of `alpha`, of value 2.
    async fn hand_older_record(&self) {
        let batch = RelayRecordBatch::single(
            self.holder.schema.clone(),
            Some(self.alpha.clone()),
            relay_row(2, 2),
            AckSet::empty(),
        )
        .assured("the row builds");
        self.holder
            .input
            .broadcast(batch)
            .await
            .assured("the state task takes the row");
    }

    /// Tells the unit what the lookup of `alpha` finds: this unit alone holds a row of it. No other
    /// unit runs here to answer one.
    async fn locate(&self) {
        let located = RowClaimProgress::Located {
            key: self.alpha.clone(),
            result: Ok(Some(self.holder.subject.holder)),
        };
        self.holder
            .task
            .commands
            .send(RelayStateCommand::PartitionClaim(located))
            .await
            .assured("the state task takes the key's location");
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
            .charge_owned(MemoryClass::Bulk, row.batch)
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
        let subject = &self.holder.subject;
        let forget = ask_holder(&self.holder.task.commands, subject, |reply| {
            RelayStateCommand::PartitionKey(RowHolderRequest {
                epoch: subject.epoch,
                step: RowHolderStep::Forget {
                    keys: vec![PartitionCatalogKey::from(&self.alpha)],
                    reply,
                },
            })
        });
        timeout(BUDGET, forget)
            .await
            .assured("the unit answers a forget at once")
            .assured("a unit in the claimant's epoch takes the forget");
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
    let former = FormerUnit::start(2, FORMER_LIFETIME).await;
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

/// An older record kept the key here before the claimant's partition placed a newer one, which
/// therefore began the key anew there. The row stays, whatever the claimant asks.
#[nervix_primitives::test]
async fn a_row_its_own_partition_keeps_is_released_to_no_claimant() {
    let former = FormerUnit::start(FORMER_LIFETIME, 3).await;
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
