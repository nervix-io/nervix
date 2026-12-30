//! Whose word a processor unit goes by for a counted batch while its partition count changes.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of a unit that learns about a batch whose branch a table on its node
//!   names, for keys whose partition has to be looked up and for keys whose partition follows from
//!   the key.
//! - **Depends on.** The unit's question, the node's branch tables and a loopback interconnect.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU16;

use nervix_interconnect::BranchDecisionKind;
use nervix_models::{
    ParametrizerPartitionEpoch, ParseAsType, PartitionEpochNumber, ResolvedParametrizerPartitions,
};
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    runtime::{
        branch_work::WorkOrigin,
        parametrizer_partition::TestBranchPartition,
        test_fixtures::{SilentOwner, inherited_tenant_key},
    },
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for something that happens at once, so a regression that leaves it waiting
/// fails the test instead of hanging it.
const WAIT: Duration = Duration::from_secs(30);

/// Unit 1 of a processor while the partitions of its parametrizer grow from four to eight, and
/// node-2, which owns every partition and answers nothing until a test lets it.
struct GrowingUnit {
    runtime: Runtime,
    domain: DomainName,
    epoch: PartitionEpochNumber,
    template: Arc<BranchTemplate>,
    domain_clock: DomainClock,
    course: watch::Receiver<UnitCourse>,
    tenure: watch::Receiver<UnitTenure>,
    stopping: watch::Sender<bool>,
    stop: watch::Receiver<bool>,
    owner: SilentOwner,
}

impl GrowingUnit {
    const UNIT: Unit = Unit::partition(1);

    async fn start(count: fn(NonZeroU16) -> ResolvedParametrizerPartitions) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let owner = SilentOwner::beside(&runtime).await;
        let previous = count(nonzero_ext::nonzero!(4u16));
        let current = count(nonzero_ext::nonzero!(8u16));
        let epoch = ParametrizerPartitionEpoch::changed(None, previous, current);
        install_test_domain_revision(
            &runtime,
            &domain,
            test_repartitioning_revision(&domain, &epoch, []),
            DomainRoutingSnapshot::default(),
        );
        let template = Arc::new(BranchTemplate {
            parametrizer: Some(named("by_tenant")),
            partition_transition: Some(UnitPartitionTransition {
                parametrizer: named("by_tenant"),
                epoch: epoch.number,
                current: RelayPartitioning::of_partitions(current),
                previous: RelayPartitioning::of_partitions(previous),
                holding: BTreeSet::new(),
                unit: Self::UNIT,
            }),
            ..junction_branch_template("route_orders", "orders")
        });
        let domain_clock = runtime
            .bind_domain_clock(&domain)
            .expect("the fixture installs a running unpaced clock");
        let (stopping, stop) = watch::channel(false);
        let (_, course) = watch::channel(UnitCourse::RunsOn);
        let (_, tenure) = watch::channel(UnitTenure::Stays);
        Self {
            runtime,
            domain,
            epoch: epoch.number,
            template,
            domain_clock,
            course,
            tenure,
            stopping,
            stop,
            owner,
        }
    }

    /// This node's copy of the table of partition `unit`, at version 5 and holding `branches`.
    fn table(
        &self,
        unit: Unit,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) -> TestBranchPartition {
        let partition = self.runtime.install_test_branch_partition_of_epoch(
            &self.domain,
            &named("by_tenant"),
            unit,
            self.epoch,
            self.owner.node.clone(),
        );
        partition.replace(5, branches);
        partition
    }

    /// What the unit learns about a batch counted in `key`'s branch of `incarnation`, which `table`
    /// names.
    async fn learn(
        &self,
        table: &TestBranchPartition,
        key: &BranchKey,
        incarnation: u64,
    ) -> BatchBranch {
        let mut batch = RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            Some(key.clone()),
            test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
            AckSet::empty(),
        )
        .expect("one test row forms a relay batch");
        let branch = table.count_ahead(key, incarnation);
        batch.acks.count_in(branch.carry_on(WorkOrigin::Accepted));
        let saves = UnitSaves::default();
        let dispatch = ProcessorNodeDispatchContext {
            runtime_handle: &self.runtime,
            domain: &self.domain,
            template: &self.template,
            domain_clock: &self.domain_clock,
            course: &self.course,
            saves: &saves,
            stop: &self.stop,
            tenure: &self.tenure,
        };
        timeout(
            WAIT,
            dispatch.learn_branch(&named("by_tenant"), key, &batch),
        )
        .await
        .expect("the unit learns about the batch without a word that the test withholds")
    }
}

/// The lifetime in which the unit runs a batch that it learned `learned` about, if it runs it.
fn runs_in(learned: BatchBranch) -> Option<u64> {
    match learned {
        BatchBranch::Held(incarnation) => Some(incarnation),
        BatchBranch::Ended(_) | BatchBranch::UnnamedAtStop(_) => None,
    }
}

/// A key that names the external partition it came from can be found again in the unit that gave
/// its part away, and the part then starts again there. What it takes would be lost when the
/// claimant has the unit forget the key. So a table that lists the branch as given away does not
/// let the unit run a batch of it. The unit asks the owner, and refuses the batch when the branch
/// is gone from its table.
#[nervix_primitives::test]
async fn a_counted_batch_of_a_branch_that_was_given_away_goes_back_to_its_source() {
    let mut unit = GrowingUnit::start(ResolvedParametrizerPartitions::Inherited).await;
    let gone = inherited_tenant_key("gone", 1, unit.epoch);
    let table = unit.table(GrowingUnit::UNIT, [(gone.clone(), 3)]);
    table.publish(6, [(gone.clone(), 3, BranchDecisionKind::Release)]);
    unit.owner.answer_with(7, []);

    let learned = unit.learn(&table, &gone, 3).await;
    assert!(matches!(learned, BatchBranch::Ended(_)));
    unit.owner.until_asked().await;
}

/// The table on the unit's node can be behind its owner's. The unit asks before it refuses a batch
/// of a branch that its partition gave away, and runs the batch when the partition has the branch
/// again.
#[nervix_primitives::test]
async fn a_counted_batch_of_a_branch_that_its_partition_has_again_runs() {
    let mut unit = GrowingUnit::start(ResolvedParametrizerPartitions::Inherited).await;
    let back = inherited_tenant_key("back", 1, unit.epoch);
    let table = unit.table(GrowingUnit::UNIT, [(back.clone(), 3)]);
    table.publish(6, [(back.clone(), 3, BranchDecisionKind::Release)]);
    unit.owner.answer_with(7, [(back.clone(), 3)]);

    assert_eq!(runs_in(unit.learn(&table, &back, 3).await), Some(3));
    unit.owner.until_asked().await;
}

/// The unit runs a batch at once, and asks nobody, while its own partition still has the branch,
/// draining or not. The same goes for a branch that the partition has to which entry points route
/// the key by now.
#[nervix_primitives::test]
async fn a_counted_batch_runs_at_once_while_a_partition_has_its_branch() {
    let unit = GrowingUnit::start(ResolvedParametrizerPartitions::Inherited).await;
    let lives = inherited_tenant_key("lives", 1, unit.epoch);
    let drains = inherited_tenant_key("drains", 1, unit.epoch);
    let table = unit.table(GrowingUnit::UNIT, [(lives.clone(), 2), (drains.clone(), 3)]);
    table.publish(6, [(drains.clone(), 3, BranchDecisionKind::Drain)]);
    let elsewhere = inherited_tenant_key("elsewhere", 5, unit.epoch);
    let table_of_its_place = unit.table(Unit::partition(5), [(elsewhere.clone(), 4)]);

    assert_eq!(runs_in(unit.learn(&table, &lives, 2).await), Some(2));
    assert_eq!(runs_in(unit.learn(&table, &drains, 3).await), Some(3));
    assert_eq!(
        runs_in(unit.learn(&table_of_its_place, &elsewhere, 4).await),
        Some(4),
        "the partition a key belongs to decides about it as well"
    );
}

/// A unit that is told to stop waits for no owner. It refuses the batch of a branch that its
/// partition gave away.
#[nervix_primitives::test]
async fn a_stopping_unit_refuses_a_counted_batch_of_a_branch_that_was_given_away() {
    let unit = GrowingUnit::start(ResolvedParametrizerPartitions::Inherited).await;
    let gone = inherited_tenant_key("gone", 1, unit.epoch);
    let table = unit.table(GrowingUnit::UNIT, [(gone.clone(), 3)]);
    table.publish(6, [(gone.clone(), 3, BranchDecisionKind::Release)]);
    unit.stopping.send_replace(true);

    let learned = unit.learn(&table, &gone, 3).await;
    assert!(
        matches!(learned, BatchBranch::UnnamedAtStop(_)),
        "the batch goes back to its source without the owner's answer"
    );
}

/// Where a key's partition follows from the key, nothing starts a part again that its unit gave
/// away. The part that still runs takes the batch, and the claimant gets its effect with the part's
/// state, so the unit needs no owner's answer.
#[nervix_primitives::test]
async fn a_counted_batch_of_a_key_with_a_computed_place_runs_in_the_part_that_is_still_here() {
    let unit = GrowingUnit::start(ResolvedParametrizerPartitions::Direct).await;
    let given_away = string_branch_key("tenant", "acme").expect("one field forms a branch key");
    let table = unit.table(GrowingUnit::UNIT, [(given_away.clone(), 3)]);
    table.publish(6, [(given_away.clone(), 3, BranchDecisionKind::Release)]);

    assert_eq!(runs_in(unit.learn(&table, &given_away, 3).await), Some(3));
}
