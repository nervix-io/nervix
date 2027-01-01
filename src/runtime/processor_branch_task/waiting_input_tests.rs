//! What a processor unit does about batches that no branch reads, where the unit, its branches and the
//! partition's owner cross each other.
//!
//! Layer: test harness.
//!
//! - **Owns.** The cases in which a branch lets go of its input or lacks a part of a relay, in which the
//!   lifetime a batch belongs to is not the one the unit holds, and in which the unit's part of a branch
//!   appears from elsewhere while a batch's branch opens.
//! - **Depends on.** A unit without its loop, branches whose tasks the test holds, and the partition
//!   table the test publishes.
//! - **Must not know.** What a real branch does with a batch, or the unit's commands, restore and claims.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::BranchDecisionKind;
use nervix_models::{ExternalPartition, InheritedPartitionOrigin, PartitionEpochNumber};
use nervix_primitives::time::{sleep, timeout};
use nonzero_ext::nonzero;

use super::*;
use crate::{
    runtime::{
        parametrizer_partition::TestBranchPartition,
        processor_branch_task::stepped_unit::SteppedUnit,
        processor_partition_moves::ReleasedProcessorBranch,
        test_fixtures::{
            held_branch::TestTenant, processor_feed::ProcessorFeed, schedule_parametrizer,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
};

/// How long a test waits for something that happens at once, so a regression that leaves it waiting
/// fails the test instead of hanging it.
const WAIT: Duration = Duration::from_secs(30);

/// When a test's branch last took input before the test began.
fn long_ago() -> Timestamp {
    Timestamp::from_unix_nanos(1_000_000_000)
}

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("one string field forms a key")
}

/// A unit parametrized by tenant that reads the relay `orders`. This node's table of the partition,
/// which the test changes, answers for the partition's owner, as it does once a unit was told to stop.
struct TableUnit {
    unit: SteppedUnit,
    orders: ProcessorFeed,
    partition: TestBranchPartition,
}

impl TableUnit {
    /// The table names each of `branches` with the number of its lifetime.
    fn naming(branches: impl IntoIterator<Item = (&'static str, u64)>) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let partition = runtime.install_test_branch_partition(
            &domain,
            &named("by_tenant"),
            Unit::SINGLE,
            named("node-1"),
            branches
                .into_iter()
                .map(|(name, incarnation)| (tenant(name), incarnation)),
        );
        let orders = ProcessorFeed::of_tenants(&runtime, &domain, &named("orders"), 1);
        let unit = SteppedUnit::of_tenant_junction(&runtime, &domain, &[&orders]);
        unit.stop.send_replace(true);
        Self {
            unit,
            orders,
            partition,
        }
    }

    /// Puts a batch of `key` into the relay, and has the unit find it there.
    async fn finds(&self, key: &Option<BranchKey>) -> (FoundInput, AckCompletion) {
        let source = send(&self.orders, key, 1).await;
        let found = self
            .unit
            .found()
            .assured("no branch reads the batch, so it waits with the unit");
        assert_eq!(&found.key, key);
        (found, source)
    }

    /// The lifetime in which the unit holds the branch of `key`.
    fn holds(&self, key: &Option<BranchKey>) -> Option<u64> {
        let part = self.unit.parts.part(key)?;
        Some(part.incarnation)
    }
}

/// Puts a batch of `key` that carries `value` into `orders`, and returns what will tell its source how
/// it ended.
async fn send(orders: &ProcessorFeed, key: &Option<BranchKey>, value: i64) -> AckCompletion {
    let (acks, source) = AckSet::root();
    orders.publish(valued_batch(key.clone(), value, acks)).await;
    source
}

/// Waits until the branch of `key` let go of its input, as it does when it finds a batch while the
/// table does not name the branch's lifetime.
async fn until_it_lets_go(unit: &SteppedUnit, key: &Option<BranchKey>) {
    timeout(WAIT, async {
        loop {
            let slot = unit
                .parts
                .get(key)
                .assured("nothing removes the branch from the unit");
            let task = slot.live().assured("no step changes the branch");
            if task.has_let_go() {
                return;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the branch lets go of a batch that is not of its lifetime");
}

/// Waits until `tenant`'s branch took a batch, answers the batch as done, and returns its value.
async fn next_taken(tenant: &mut TestTenant) -> i64 {
    let taken = timeout(WAIT, tenant.took.recv())
        .await
        .assured("the branch takes the batch at once")
        .assured("the branch runs");
    taken.ack_success();
    value_of(&taken)
}

/// The key's lifetime can leave the unit's partition and come back under its number. A branch whose
/// lifetime the table no longer names lets go of its input, which waits with the unit. Once the table
/// names the lifetime again, the same branch reads on where it stopped.
#[nervix_primitives::test]
async fn a_branch_that_let_go_reads_on_once_its_lifetime_is_named_again() {
    let TableUnit {
        mut unit,
        orders,
        partition,
    } = TableUnit::naming([("acme", 1)]);
    let mut acme = TestTenant::enter(&mut unit, "acme", 1, long_ago());
    let first = send(&orders, &acme.key, 1).await;
    unit.look_after_input().await;
    assert_eq!(next_taken(&mut acme).await, 1);
    assert_eq!(source_answer(first).await, AckOutcome::Ack);

    partition.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
    let second = send(&orders, &acme.key, 2).await;
    until_it_lets_go(&unit, &acme.key).await;
    assert_eq!(orders.unread(), 1, "the batch waits with the unit");

    partition.replace(3, [(tenant("acme"), 1)]);
    unit.look_after_input().await;
    assert_eq!(next_taken(&mut acme).await, 2);
    assert_eq!(source_answer(second).await, AckOutcome::Ack);
}

/// A key whose state moved to another unit is refused here, so that its source sends it to the unit
/// that has the state. The state this unit released stays for the unit that claims it.
#[nervix_primitives::test]
async fn a_batch_of_a_released_key_goes_back_to_its_source() {
    let mut table = TableUnit::naming([("acme", 1)]);
    let acme = release_acme(&mut table.unit);

    let source = send(&table.orders, &acme, 1).await;
    table.unit.look_after_input().await;

    assert_eq!(
        source_answer(source).await,
        AckOutcome::NoAck(
            "the key moved to the partition its parametrizer's count places it in".to_string()
        )
    );
    assert_eq!(table.orders.unread(), 0);
    assert_eq!(table.holds(&acme), Some(1));
}

/// The table can name a newer lifetime of a key than the one whose state this unit released. The batch
/// belongs to that lifetime, so it waits until the released one has left the unit and then begins the
/// new one.
#[nervix_primitives::test]
async fn a_batch_of_a_released_keys_next_lifetime_waits_until_the_released_one_left() {
    let mut table = TableUnit::naming([("acme", 2)]);
    let acme = release_acme(&mut table.unit);
    let (found, source) = table.finds(&acme).await;
    assert!(matches!(table.unit.attend(&found), Attention::Unopened));
    let mut opening = table.unit.open(found);
    let learned = opening.progress().await;

    let turn = table.unit.go_on(opening, learned).await;
    let OpeningTurn::Superseded(found) = turn else {
        panic!("the unit holds another lifetime than the one the table names");
    };
    assert_eq!(table.orders.unread(), 1, "the batch goes on waiting");

    let unit = &mut table.unit;
    begin_owner_removals(
        &unit.context,
        &unit.template,
        [found.key],
        &mut unit.parts,
        &mut unit.steps,
    );
    assert!(
        unit.steps.is_idle(),
        "released state leaves without a branch to stop"
    );
    unit.look_again().await;
    assert_eq!(source_answer(source).await, AckOutcome::Ack);
    assert_eq!(table.holds(&acme), Some(2));
}

/// The owner of the key's partition began a later lifetime of the key while the unit still runs the
/// key's branch of an earlier one. That branch can have a result left to send, so the unit stops it as
/// a step beside whatever else it answers. The batch of the later lifetime keeps its place in the relay
/// until the step has ended, and then begins the branch of its own lifetime.
#[nervix_primitives::test]
async fn a_batch_of_a_keys_next_lifetime_waits_while_the_branch_of_the_earlier_one_stops() {
    let mut table = TableUnit::naming([("acme", 2)]);
    let mut acme = TestTenant::enter(&mut table.unit, "acme", 1, long_ago());
    let (found, source) = table.finds(&acme.key).await;
    assert!(matches!(table.unit.attend(&found), Attention::Settled));
    until_it_lets_go(&table.unit, &acme.key).await;

    let unit = &mut table.unit;
    let found = unit
        .found()
        .assured("the branch leaves a batch of another lifetime with the unit");
    assert!(matches!(unit.attend(&found), Attention::Unopened));
    let mut opening = unit.open(found);
    let learned = opening.progress().await;
    let OpeningTurn::Superseded(found) = unit.go_on(opening, learned).await else {
        panic!("the unit holds another lifetime than the one the table names");
    };

    begin_owner_removals(
        &unit.context,
        &unit.template,
        [found.key.clone()],
        &mut unit.parts,
        &mut unit.steps,
    );
    assert!(
        unit.steps.branch_step_runs(),
        "the unit stops the branch beside its other work"
    );
    let told = timeout(WAIT, &mut acme.told_to_stop)
        .await
        .assured("the step tells the branch to stop at once")
        .assured("the branch reports being told to stop");
    assert!(
        matches!(told, ProcessorBranchStopMode::Evict),
        "the branch may send the results it left: {told:?}"
    );
    assert!(matches!(unit.attend(&found), Attention::Settled));
    assert_eq!(
        table.orders.unread(),
        1,
        "the batch waits as long as the branch is stopping"
    );

    acme.take_its_end()
        .send(())
        .assured("the branch waits to end");
    let Some(StepDone::Stopped(stopped)) = timeout(WAIT, unit.steps.next_done())
        .await
        .assured("the step ends once the branch has ended")
    else {
        panic!("the removal of a branch reports that it stopped");
    };
    finish_branch_stops(&unit.context, &unit.template, &mut unit.parts, stopped);
    assert!(
        acme.took.recv().await.is_none(),
        "the earlier lifetime ended without taking the batch"
    );

    unit.look_again().await;
    assert_eq!(source_answer(source).await, AckOutcome::Ack);
    assert_eq!(table.holds(&acme.key), Some(2));
}

/// Gives `unit` the state it released of acme's branch, which ran here in its first lifetime.
fn release_acme(unit: &mut SteppedUnit) -> Option<BranchKey> {
    let acme = Some(tenant("acme"));
    unit.parts.restored(
        acme.clone(),
        long_ago(),
        1,
        ProcessorBranchSlot::Released(ReleasedProcessorBranch {
            last_activity: long_ago(),
            incarnation: 1,
            checkpoints: Vec::new(),
            start: holder_start(4),
            claimed_copy: None,
            wasm_generation: None,
        }),
    );
    acme
}

/// The pass over the partition's decisions can create the unit's part of a branch while the unit asks
/// about the branch's first batch. That part takes the batch, and the unit builds no second one.
#[nervix_primitives::test]
async fn a_branch_created_while_the_unit_asks_about_its_batch_takes_the_batch() {
    let mut table = TableUnit::naming([("acme", 2)]);
    let (found, source) = table.finds(&Some(tenant("acme"))).await;
    let mut opening = table.unit.open(found);
    let learned = opening.progress().await;

    let mut created = TestTenant::enter(&mut table.unit, "acme", 2, long_ago());
    let turn = table.unit.go_on(opening, learned).await;

    assert!(matches!(turn, OpeningTurn::Over(_)));
    assert_eq!(next_taken(&mut created).await, 1);
    assert_eq!(source_answer(source).await, AckOutcome::Ack);
}

/// The build of a branch can wait for capacity for so long that the key is in its next lifetime when
/// the build ends. The part the unit has by then takes the batch, and the built one never runs.
#[nervix_primitives::test]
async fn a_branch_built_too_late_leaves_its_batch_to_the_keys_present_lifetime() {
    let mut table = TableUnit::naming([("acme", 1)]);
    let acme = Some(tenant("acme"));
    let (found, source) = table.finds(&acme).await;
    let opening = table.unit.open(found);
    let BeginProcessorBuild::Claimed(guard) = table.unit.parts.begin_building(&acme, 1) else {
        panic!("the test unit has no branch for acme yet");
    };
    let built = PreparedProcessorBranch::prepare(
        table.unit.context.clone(),
        &table.unit.template,
        acme.clone(),
        ProcessorBranchLifetime::Appeared,
        1,
        BranchWasmGeneration::Recorded,
        &RetainedStateOpening::OnNodeExecutor,
    )
    .await
    .map(Box::new);

    table.partition.replace(2, [(tenant("acme"), 2)]);
    let mut present = TestTenant::enter(&mut table.unit, "acme", 2, long_ago());
    let built = OpeningProgress::Built {
        incarnation: 1,
        built: Some(Box::new(NewBranchBuild::Built {
            guard,
            result: built,
        })),
    };
    let turn = table.unit.go_on(opening, built).await;

    assert!(matches!(turn, OpeningTurn::Over(_)));
    assert_eq!(next_taken(&mut present).await, 1);
    assert_eq!(source_answer(source).await, AckOutcome::Ack);
    assert_eq!(table.holds(&acme), Some(2));
}

/// A branch begins to read all of its relays at once. While one of them has no part of the branch,
/// because this node holds no table of the relay's partition yet, the branch reads none of them, and
/// its batches stay where they are. Once every relay has its part, the branch reads.
#[nervix_primitives::test]
async fn a_branch_reads_none_of_its_relays_before_each_has_its_part() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let install = |parametrizer: &ParametrizerName| {
        runtime.install_test_branch_partition(
            &domain,
            parametrizer,
            Unit::SINGLE,
            named("node-1"),
            [(tenant("acme"), 1)],
        )
    };
    let _of_orders = install(&named("by_tenant"));
    let orders = ProcessorFeed::of_tenants(&runtime, &domain, &named("orders"), 1);
    // The relays of one processor share their parametrizer. Another one stands here for a relay whose
    // partition this node learns of later.
    let by_region = named::<ParametrizerName>("by_region");
    let invoices = ProcessorFeed::parametrized(
        &runtime,
        &domain,
        &by_region,
        &named("invoices"),
        1,
        RelayPartitioning::Whole,
    );
    let mut unit = SteppedUnit::of_tenant_junction(&runtime, &domain, &[&orders, &invoices]);
    unit.stop.send_replace(true);
    let mut acme = TestTenant::enter(&mut unit, "acme", 1, long_ago());
    let source = send(&orders, &acme.key, 1).await;

    unit.look_after_input().await;
    assert_eq!(orders.unread(), 1);
    let slot = unit
        .parts
        .get(&acme.key)
        .assured("nothing removes the branch from the unit");
    let task = slot.live().assured("no step changes the branch");
    assert!(
        !task.reads_for_itself(),
        "the branch lacks its part of one relay"
    );

    let _of_invoices = install(&by_region);
    unit.look_again().await;
    assert_eq!(next_taken(&mut acme).await, 1);
    assert_eq!(source_answer(source).await, AckOutcome::Ack);
}

/// A key that names a broker's partition as its origin keeps its branch when a record of it comes
/// through another partition. The branch tells the partition's owner of each batch with the key that
/// batch carries, so the owner's table and the unit's lifecycle name the origin of the last one.
#[nervix_primitives::test]
async fn a_branch_reports_each_batch_with_the_origin_its_key_names() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    attach_loopback_cluster(&runtime, &named("node-1")).await;
    schedule_parametrizer(&runtime, &domain);
    let partition = runtime.install_test_owned_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
    );
    let orders = ProcessorFeed::of_tenants(&runtime, &domain, &named("orders"), 1);
    let mut unit = SteppedUnit::of_tenant_junction(&runtime, &domain, &[&orders]);
    let came_through = |partition, epoch| {
        BranchKey::from_inherited_fields(
            [(
                FieldName::parse("tenant").assured("the field name is valid"),
                RuntimeValue::String("acme".to_owned()),
            )],
            InheritedPartitionOrigin {
                partition: ExternalPartition::new(partition),
                epoch: PartitionEpochNumber::new(epoch),
                unit: Unit::SINGLE,
            },
        )
        .assured("one string field forms a key")
    };
    let first = came_through(7, nonzero!(1u64));
    let second = came_through(13, nonzero!(2u64));
    partition.place(&first, long_ago()).await;

    for (value, key) in [(1, &first), (2, &second)] {
        let source = send(&orders, &Some(key.clone()), value).await;
        unit.look_after_input().await;
        assert_eq!(source_answer(source).await, AckOutcome::Ack);

        let entries = unit.parts.snapshot_entries();
        let [entry] = entries.as_slice() else {
            panic!("the unit runs one branch");
        };
        let held_key = entry.key.as_ref().assured("the branch has a key");
        assert_eq!(held_key.inherited_origin(), key.inherited_origin());
    }
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_interleavings;
    use nervix_primitives::task::{spawn, yield_now};

    use super::*;

    const JOINS: &str = "Shuttle fails an execution when a model task panics";

    /// The table drains acme's branch and then names it again under the same lifetime, while a producer
    /// goes on sending. Whenever that happens relative to the producer's batches, the branch takes each
    /// of them once and in the order they were sent, or the unit refuses it once, and none is left in
    /// the relay.
    #[test]
    fn shuttle_a_batch_is_taken_or_refused_once_while_its_branch_lets_go_and_reads_on() {
        check_interleavings(|| {
            shuttle::future::block_on(async {
                let TableUnit {
                    mut unit,
                    orders,
                    partition,
                } = TableUnit::naming([("acme", 1)]);
                let mut acme = TestTenant::enter(&mut unit, "acme", 1, long_ago());
                let key = acme.key.clone();
                let taking = spawn(async move {
                    let mut taken = Vec::new();
                    while let Some(batch) = acme.took.recv().await {
                        nervix_primitives::task::consume_budget().await;
                        taken.push(value_of(&batch));
                        batch.ack_success();
                    }
                    taken
                });
                let answers = spawn({
                    let orders = orders.clone();
                    async move {
                        let mut sources = Vec::new();
                        for value in 1..=3 {
                            nervix_primitives::task::consume_budget().await;
                            sources.push(send(&orders, &key, value).await);
                        }
                        let mut answers = Vec::new();
                        for source in sources {
                            answers.push(source.wait().await);
                        }
                        answers
                    }
                });
                let deciding = spawn(async move {
                    partition.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
                    yield_now().await;
                    partition.replace(3, [(tenant("acme"), 1)]);
                });

                let answers = unit.look_after_input_until(answers).await.assured(JOINS);
                deciding.await.assured(JOINS);
                assert_eq!(orders.unread(), 0);
                drop(unit);
                let taken = taking.await.assured(JOINS);
                assert!(taken.is_sorted(), "the branch keeps the producer's order");
                for (value, answer) in (1..=3).zip(answers) {
                    match answer {
                        AckOutcome::Ack => {
                            assert!(taken.contains(&value), "only the branch runs batch {value}");
                        }
                        AckOutcome::NoAck(reason) => assert!(
                            !taken.contains(&value),
                            "the branch took batch {value}, which was refused: {reason}"
                        ),
                        AckOutcome::Stopped => {
                            assert!(
                                !taken.contains(&value),
                                "the branch took batch {value}, which was stopped"
                            );
                        }
                    }
                }
            });
        });
    }
}
