//! Materialized relay unit state task tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of one materialized relay unit's state task in a partition
//!   transition: what it parks, what a retired transition does with it, what it leaves undone while
//!   its node copies the paused domain, and which rows a late forget still deletes; the holding
//!   units that the tests of its forgets share.
//! - **Depends on.** The relay state task, its partition moves and the runtime test fixtures.
//! - **Must not know.** Production control-plane orchestration, how the leader retires a
//!   transition, or how a claim crosses nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_branches::EpochLifetimes;
use nervix_execution::{CapacityWaits, DataKind};
use nervix_interconnect::{
    PartitionCatalogKey, PartitionClaimOutcome, PartitionClaimSubject, ReleasedKey,
    RemoteOperationFailure, RuntimeState,
    state_change::{HolderVisit, VisitedKey},
};
use nervix_models::{
    DomainStatus, KeyVisit, MaterializedRelayState, ModelKind, ModelName, NodeRef, NodeUnitRef,
    ParametrizerPartitionEpoch, ParseAsType, PartitionEpochNumber, SchemaFingerprint, Timestamp,
};
use nervix_primitives::{
    task::{spawn, yield_now},
    time::{sleep, timeout},
};

use super::{
    lost_owners::LOST_OWNER_REFUSAL,
    materialized_partition_moves::{RowClaimProgress, RowHolderRequest, RowHolderStep, TakenRow},
    materialized_state::{MaterializedRelayStateRead, PublishedMaterializedRow},
    partition_claims::{CatalogedKey, LocatedKey, PartitionClaimError, ReadCatalog},
    partition_holdings::ask_holder,
    state_change::{
        lookup::StatePlace,
        moves::{RangeVisits, VisitedKeys},
    },
    state_replication::HeldBy,
    stored_revision::StoredRevision,
    *,
};
#[cfg(feature = "shuttle")]
use crate::runtime::test_fixtures::let_the_raced_work_go_on;
use crate::{
    runtime::{
        single_worker_executor,
        test_fixtures::{TestUnitFreeze, holder_start, inherited_tenant_key},
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

#[cfg(feature = "shuttle")]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_claim_shuttle_tests.rs"]
mod claim_shuttle_tests;
#[cfg(feature = "testing")]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_forget_confirmation_tests.rs"]
mod forget_confirmation;
#[cfg(feature = "shuttle")]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_forget_shuttle_tests.rs"]
mod forget_shuttle_tests;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_claim_offer_tests.rs"]
mod claim_offers;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_renewed_key_tests.rs"]
mod renewed_keys;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_list_confirmation_tests.rs"]
mod list_confirmation;

fn direct(count: u16) -> ResolvedParametrizerPartitions {
    ResolvedParametrizerPartitions::Direct(
        std::num::NonZeroU16::new(count).assured("the fixture uses positive partition counts"),
    )
}

fn partitioning(count: u16) -> RelayPartitioning {
    RelayPartitioning::of_partitions(direct(count))
}

/// A materialized relay unit whose branch's keys move between units parks a batch of a key whose
/// row may lie in another unit. When the transition retires, every row lies in its partition, so
/// the unit applies the batch where it waits and withdraws its published holdings.
#[nervix_primitives::test]
async fn a_retired_transition_applies_the_batch_its_materialized_unit_parked() {
    let runtime = Runtime::default();
    let ClaimantFixture {
        unit,
        transition,
        task,
        input,
        read,
        schema,
    } = start_claimant(&runtime).await;
    let domain = &unit.entity.domain;
    let held = || {
        runtime.partition_transition_holdings(domain, &transition.parametrizer, transition.epoch)
    };

    let beta = string_branch_key("tenant", "beta");
    input
        .broadcast(
            RelayRecordBatch::single(schema, beta.clone(), relay_row(1, 1), AckSet::empty())
                .expect("materialized batch should build"),
        )
        .await
        .expect("materialized batch should queue");
    // No unit of the previous count answers in this runtime, so the batch waits for the catalog
    // of the rows they hold, holding its work. It is the work of this unit, whose move waits for it.
    let counters = runtime.unit_quiesce_counters(
        domain,
        NodeUnitRef::new(unit.entity.node.clone(), unit.unit),
    );
    timeout(Duration::from_secs(30), async {
        while counters.outstanding_work() == 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unit takes the batch");
    assert!(
        read.record(&beta).is_none(),
        "a batch whose key may lie in another unit waits for its row"
    );

    task.commands
        .send(RelayStateCommand::TransitionRetired)
        .await
        .expect("the unit takes its retirement");
    timeout(Duration::from_secs(30), async {
        while read.record(&beta).is_none() || counters.outstanding_work() != 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a retired unit applies the batch it parked");
    assert!(
        held().is_empty(),
        "a retired unit withdraws the holdings it published"
    );
    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .expect("relay state task should stop");
}

/// A planned move captures the rows of a unit while the unit is frozen. A row another unit gives
/// this one meanwhile would stay behind with this owner, and its holder would be told to forget it.
/// The frozen unit leaves it with its holder, and takes it in once the freeze ends.
#[nervix_primitives::test]
async fn a_frozen_materialized_unit_takes_in_a_claimed_row_only_once_its_freeze_ends() {
    let runtime = Runtime::default();
    let claimant = start_claimant(&runtime).await;
    let beta = string_branch_key("tenant", "beta");
    let claimed = || {
        let transition = &claimant.transition;
        let holdings = runtime.partition_transition_holdings(
            &claimant.unit.entity.domain,
            &transition.parametrizer,
            transition.epoch,
        );
        let [unit] = holdings.as_slice() else {
            panic!("the one unit in the transition publishes its holdings");
        };
        unit.counts.claimed
    };
    let freeze = TestUnitFreeze::of(&runtime, claimant.unit.clone());

    let report = RowClaimProgress::Claimed {
        key: beta.clone().assured("a tenant forms a branch key"),
        copies: LocatedKey::only_in(Unit::partition(1)),
        result: Ok(Some(TakenRow {
            row: relay_row(41, 1),
            start: holder_start(1),
        })),
    };
    let taken = claimant
        .task
        .commands
        .send(RelayStateCommand::PartitionClaim(report))
        .await;
    assert!(taken.is_ok(), "the unit takes its claim's report");
    // The unit answers its commands in order, so it has handled the report once it answers this.
    let subject = PartitionClaimSubject {
        domain: claimant.unit.entity.domain.clone(),
        entity: claimant.unit.entity.node.clone(),
        epoch: claimant.transition.epoch,
        holder: claimant.unit.unit,
        claimant: Unit::partition(1),
    };
    let lambda = string_branch_key("tenant", "lambda");
    let answer = timeout(
        Duration::from_secs(30),
        runtime.release_materialized_row(&claimant.task.commands, &subject, &lambda),
    )
    .await
    .assured("a frozen unit answers its commands")
    .assured("the unit runs in the epoch it is asked in");
    assert_eq!(answer, PartitionClaimOutcome::NotHeld);
    assert!(
        claimant.read.record(&beta).is_none(),
        "a frozen unit's rows stay as its move captures them"
    );
    assert_eq!(claimed(), 0, "the row still belongs to its holder");

    freeze.lift();
    until_rows(&claimant.read, || claimant.read.record(&beta).is_some()).await;
    // The holdings follow the row, before the holder is asked to forget it.
    timeout(Duration::from_secs(30), async {
        while claimed() == 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("the unit claims the row once its freeze ended");
    claimant
        .task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .assured("the state task stops");
}

/// While every node stops, a node that has to help move a row can be gone for good. The unit then
/// refuses the batches that wait for the row, which their source sends again. The row's holder stays
/// known, so the next batch asks for the row again instead of writing one without it.
#[nervix_primitives::test]
async fn a_materialized_unit_refuses_the_batches_of_a_row_once_a_node_that_has_to_help_move_it_is_lost()
 {
    let runtime = Runtime::default();
    let claimant = start_claimant(&runtime).await;
    let holder = Unit::partition(1);
    let beta = string_branch_key("tenant", "beta").assured("a tenant forms a branch key");

    let unread = claimant.park_row(&runtime, &beta, 1).await;
    claimant
        .report(RowClaimProgress::CatalogRead(Err(claimant.lost_owner())))
        .await;
    assert_refused(unread, LOST_OWNER_REFUSAL).await;

    let catalog = ReadCatalog::naming([CatalogedKey {
        key: beta.clone(),
        holder,
    }]);
    claimant
        .report(RowClaimProgress::CatalogRead(Ok(catalog)))
        .await;
    let unclaimed = claimant.park_row(&runtime, &beta, 2).await;
    let failed = RowClaimProgress::Claimed {
        key: beta.clone(),
        copies: LocatedKey::only_in(holder),
        result: Err(claimant.lost_owner()),
    };
    claimant.report(failed).await;
    assert_refused(unclaimed, LOST_OWNER_REFUSAL).await;
    assert_eq!(
        value_of(&claimant.read, &beta),
        None,
        "the key has no row here without the one its holder has"
    );

    let next = claimant.park_row(&runtime, &beta, 3).await;
    let taken = RowClaimProgress::Claimed {
        key: beta.clone(),
        copies: LocatedKey::only_in(holder),
        result: Ok(Some(TakenRow {
            row: relay_row(41, 1),
            start: holder_start(1),
        })),
    };
    claimant.report(taken).await;
    timeout(Duration::from_secs(30), async {
        while value_of(&claimant.read, &beta) != Some(RuntimeValue::I64(3)) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the next batch writes its row over the one the unit took");
    drop(next);
    claimant
        .task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .assured("the state task stops");
}

/// A statement that changes rows has the unit ask for a row as a batch does, and that can end the
/// same way. The row then still lies with its holder, so the unit cannot say that the branch has
/// none. It drops the statement's question, and the statement asks the unit's next run. Only a
/// holder that answers tells that there is no row.
#[nervix_primitives::test]
async fn a_materialized_unit_answers_no_statement_about_a_row_once_a_node_that_has_to_help_move_it_is_lost()
 {
    let runtime = Runtime::default();
    let claimant = start_claimant(&runtime).await;
    let holder = Unit::partition(1);
    let beta = string_branch_key("tenant", "beta").assured("a tenant forms a branch key");
    let claimed = |result| RowClaimProgress::Claimed {
        key: beta.clone(),
        copies: LocatedKey::only_in(holder),
        result,
    };

    // The unit takes its commands in order, and looks for the row before it takes the next one.
    let unread = claimant.seek(&beta).await;
    claimant
        .report(RowClaimProgress::CatalogRead(Err(claimant.lost_owner())))
        .await;
    assert_unanswered(unread).await;

    let unclaimed = claimant.seek(&beta).await;
    let catalog = ReadCatalog::naming([CatalogedKey {
        key: beta.clone(),
        holder,
    }]);
    claimant
        .report(RowClaimProgress::CatalogRead(Ok(catalog)))
        .await;
    claimant.report(claimed(Err(claimant.lost_owner()))).await;
    assert_unanswered(unclaimed).await;

    let found = claimant.seek(&beta).await;
    claimant.report(claimed(Ok(None))).await;
    let places = timeout(Duration::from_secs(30), found)
        .await
        .assured("the holder's answer settles where the row is")
        .assured("the unit answers the statement");
    assert!(matches!(places.as_slice(), [StatePlace::Absent]));
    claimant
        .task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .assured("the state task stops");
}

/// Asserts that the unit drops a statement's question without an answer, while it runs on.
async fn assert_unanswered(question: oneshot::Receiver<Vec<StatePlace<PublishedMaterializedRow>>>) {
    let answer = timeout(Duration::from_secs(30), question)
        .await
        .assured("the unit drops the question of a claim it gave up");
    assert!(answer.is_err(), "the unit cannot tell where the row is");
}

/// Asserts that a batch goes back to its source for `reason`, although it waited for its row.
async fn assert_refused(completion: AckCompletion, reason: &str) {
    let outcome = timeout(Duration::from_secs(30), completion.wait())
        .await
        .assured("a unit refuses at once what would wait in vain");
    assert_eq!(outcome, AckOutcome::NoAck(reason.to_string()));
}

/// Hands `batch` to the state task of `unit`, which reads `input`, and waits until the task has
/// taken it. The batch is applied or parked before the task takes another command.
async fn hand_in(
    runtime: &Runtime,
    unit: &DomainNodeUnitRef,
    input: &RelayBroadcast<RelayRecordBatch>,
    batch: RelayRecordBatch,
) {
    let counters = runtime.unit_quiesce_counters(
        &unit.entity.domain,
        NodeUnitRef::new(unit.entity.node.clone(), unit.unit),
    );
    assert_eq!(
        counters.outstanding_work(),
        0,
        "nothing of an earlier batch holds up the unit's node"
    );
    input
        .broadcast(batch)
        .await
        .assured("the state task accepts the row");
    timeout(Duration::from_secs(30), async {
        while counters.outstanding_work() == 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the unit takes the batch");
}

/// A running unit that takes over rows from the units of a smaller partition count.
struct ClaimantFixture {
    unit: DomainNodeUnitRef,
    transition: UnitPartitionTransition,
    task: RelayStateTask,
    input: RelayBroadcast<RelayRecordBatch>,
    read: MaterializedRelayStateRead,
    schema: Arc<CompiledSchema>,
}

impl ClaimantFixture {
    /// Hands the unit a row of `value` for `key`, whose row may lie in another unit, so the batch
    /// waits. Returns what its source learns of it.
    async fn park_row(&self, runtime: &Runtime, key: &BranchKey, value: i64) -> AckCompletion {
        let (acks, completion) = AckSet::root();
        let row = relay_row(value, value);
        let batch = RelayRecordBatch::single(self.schema.clone(), Some(key.clone()), row, acks)
            .assured("the row builds");
        hand_in(runtime, &self.unit, &self.input, batch).await;
        completion
    }

    /// Reports `progress` to the unit, as one of its claim tasks does.
    async fn report(&self, progress: RowClaimProgress) {
        self.task
            .commands
            .send(RelayStateCommand::PartitionClaim(progress))
            .await
            .assured("the unit takes the report");
    }

    /// Asks the unit for the row of `key`, as a statement that changes the unit's rows does once it
    /// heard from unit 1 that the row left it.
    async fn seek(
        &self,
        key: &BranchKey,
    ) -> oneshot::Receiver<Vec<StatePlace<PublishedMaterializedRow>>> {
        let left = RangeVisits::of(&[HolderVisit {
            holder: Unit::partition(1),
            start: holder_start(1),
            keys: vec![VisitedKey {
                position: nervix_models::BranchKeyPosition::new(Vec::new()),
                fingerprint: key.fingerprint(),
                visit: KeyVisit::Left,
            }],
        }]);
        let (response, found) = oneshot::channel();
        let lookup = RecordLookup::new(
            VisitedKeys::Placed(Arc::new(left)),
            [Some(key.clone())],
            response,
        );
        self.task
            .commands
            .send(RelayStateCommand::ChangeRecords(RecordsChange::Find(
                lookup,
            )))
            .await
            .assured("the unit takes the question");
        found
    }

    /// Why a claim step ended whose node waited for another one that is gone for good.
    fn lost_owner(&self) -> Report<PartitionClaimError> {
        Report::new(PartitionClaimError::OwnerLost {
            entity: self.unit.entity.node.clone(),
        })
    }
}

/// Starts unit 5 of a parametrizer growing from four partitions to eight, without a row, and waits
/// until it takes part in the transition. Four partitions placed `beta` in unit 1.
async fn start_claimant(runtime: &Runtime) -> ClaimantFixture {
    let domain = domain("default");
    install_unpaced_test_domain(runtime, &domain);
    let unit = Unit::partition(5);
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: PartitionEpochNumber::FIRST.next(),
        current: partitioning(8),
        previous: partitioning(4),
        holding: Default::default(),
        unit,
    };
    let PreparedUnit {
        mut spec,
        input,
        read,
        persistence,
        schema,
    } = prepare_unit(runtime, &domain, transition.clone(), []).await;
    drop(persistence);
    spec.parametrizer = None;
    let entity = NodeRef::new(ModelKind::Relay, &spec.relay).in_domain(&domain);
    let task = runtime.spawn_relay_state_task(&domain, spec);
    timeout(Duration::from_secs(30), async {
        while runtime
            .partition_transition_holdings(&domain, &transition.parametrizer, transition.epoch)
            .is_empty()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("the unit publishes its holdings once it starts in the transition");
    ClaimantFixture {
        unit: DomainNodeUnitRef::new(entity, unit),
        transition,
        task,
        input,
        read,
        schema,
    }
}

struct HolderFixture {
    task: RelayStateTask,
    input: RelayBroadcast<RelayRecordBatch>,
    read: MaterializedRelayStateRead,
    subject: PartitionClaimSubject,
    schema: Arc<CompiledSchema>,
}

fn relay_row(value: i64, nanos: i64) -> RuntimeRow {
    test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(nanos))
}

fn request_beta_release(
    runtime: &Runtime,
    commands: &mpsc::Sender<RelayStateCommand>,
    subject: &PartitionClaimSubject,
) -> JoinHandle<Result<PartitionClaimOutcome, RemoteOperationFailure>> {
    let runtime = runtime.clone();
    let commands = commands.clone();
    let subject = subject.clone();
    let beta = string_branch_key("tenant", "beta");
    spawn(async move {
        runtime
            .release_materialized_row(&commands, &subject, &beta)
            .await
    })
}

/// Asks the unit behind `commands` to forget beta's row, and returns the wait for the save that
/// leaves the row out once the unit has taken the forget.
async fn forget_beta(
    commands: &mpsc::Sender<RelayStateCommand>,
    subject: &PartitionClaimSubject,
) -> Result<StoredRevision, RemoteOperationFailure> {
    let beta = string_branch_key("tenant", "beta").assured("a tenant forms a branch key");
    ask_holder(commands, subject, |reply| {
        RelayStateCommand::PartitionKey(RowHolderRequest {
            epoch: subject.epoch,
            claimant: subject.claimant,
            step: RowHolderStep::Forget {
                keys: vec![PartitionCatalogKey::from(&beta)],
                confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
                reply,
            },
        })
    })
    .await
}

fn gamma_batch(schema: &Arc<CompiledSchema>) -> RelayRecordBatch {
    RelayRecordBatch::single(
        schema.clone(),
        string_branch_key("tenant", "gamma"),
        relay_row(73, 2),
        AckSet::empty(),
    )
    .assured("the sibling row builds")
}

/// The value of the row that `read` shows for `key`.
fn value_of(read: &MaterializedRelayStateRead, key: &BranchKey) -> Option<RuntimeValue> {
    let record = read.record(&Some(key.clone()))?;
    record.row.value("value").assured("the row has its schema")
}

/// The branch of tenant `name` as a record names it that came from the external partition 1 since
/// the change of [`prepare_inherited_holder`].
fn inherited_tenant(name: &str) -> BranchKey {
    inherited_tenant_key(name, 1, PartitionEpochNumber::FIRST.next())
}

/// Sends the running unit 1 an older record of `key`, of value 2, over its `input`, and returns
/// once the unit's row has that value. No other unit answers in these tests, so the unit is told
/// through `commands` that the key lies in it.
async fn bring_back(
    key: &BranchKey,
    schema: &Arc<CompiledSchema>,
    input: &RelayBroadcast<RelayRecordBatch>,
    commands: &mpsc::Sender<RelayStateCommand>,
    read: &MaterializedRelayStateRead,
) {
    let batch = RelayRecordBatch::single(
        schema.clone(),
        Some(key.clone()),
        relay_row(2, 2),
        AckSet::empty(),
    )
    .assured("the row builds");
    input
        .broadcast(batch)
        .await
        .assured("the state task takes the row");
    // A newer row of a branch that already holds one announces nothing, so the test reads it. The
    // unit takes commands before records, and a location that it hears before the record settles
    // nothing for the record. So the unit is told again.
    timeout(Duration::from_secs(30), async {
        while value_of(read, key) != Some(RuntimeValue::I64(2)) {
            let located = RowClaimProgress::Located {
                key: key.clone(),
                result: Ok(Some(LocatedKey::only_in(Unit::partition(1)))),
            };
            commands
                .send(RelayStateCommand::PartitionClaim(located))
                .await
                .assured("the state task takes the key's location");
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the unit writes the record");
}

impl HolderFixture {
    /// Runs `prepared` on a node without a state store, where nothing saves its rows.
    fn start(runtime: &Runtime, prepared: PreparedHolder) -> Self {
        let PreparedHolder {
            domain,
            unit:
                PreparedUnit {
                    spec,
                    input,
                    read,
                    persistence,
                    schema,
                },
            subject,
        } = prepared;
        drop(persistence);
        Self {
            task: runtime.spawn_relay_state_task(&domain, spec),
            input,
            read,
            subject,
            schema,
        }
    }

    /// Has the unit forget the rows of `keys`, as a claimant does once it stored what it took.
    async fn forget(&self, keys: &[&BranchKey]) {
        let mut forgotten = Vec::with_capacity(keys.len());
        for key in keys {
            forgotten.push(PartitionCatalogKey::from(*key));
        }
        let forget = ask_holder(&self.task.commands, &self.subject, |reply| {
            RelayStateCommand::PartitionKey(RowHolderRequest {
                epoch: self.subject.epoch,
                claimant: self.subject.claimant,
                step: RowHolderStep::Forget {
                    keys: forgotten,
                    confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
                    reply,
                },
            })
        });
        let budget = Duration::from_secs(30);
        let stored = timeout(budget, forget)
            .await
            .assured("the unit answers a forget at once")
            .assured("a unit in the claimant's epoch takes the forget");
        let revision = stored.revision();
        assert!(
            timeout(budget, stored.reached())
                .await
                .assured("no forget waits for a save on a node without a state store"),
            "the claimant has nothing left to ask"
        );
        let (response, confirmed) = oneshot::channel();
        self.task
            .commands
            .send(RelayStateCommand::ForgetReplicated {
                epoch: self.subject.epoch,
                revision,
                held: HeldBy::Nobody,
                response,
            })
            .await
            .assured("the holder still runs");
        assert!(
            confirmed.await.assured("the holder still runs"),
            "a node without replicas confirms its stored forget"
        );
    }

    async fn submit_gamma(&self) {
        self.input
            .broadcast(gamma_batch(&self.schema))
            .await
            .assured("the state task accepts the sibling row");
    }
}

/// One unit of the relay `profiles` in the transition its state task is about to start in.
struct PreparedUnit {
    spec: RelayStateTaskSpec,
    input: RelayBroadcast<RelayRecordBatch>,
    read: MaterializedRelayStateRead,
    persistence: MaterializedRelayStatePersistence,
    schema: Arc<CompiledSchema>,
}

/// The unit of `profiles` that `transition` names, which holds the rows `held` at its start.
async fn prepare_unit(
    runtime: &Runtime,
    domain: &DomainName,
    transition: UnitPartitionTransition,
    held: impl IntoIterator<Item = (Option<BranchKey>, RuntimeRow)>,
) -> PreparedUnit {
    let relay = named::<RelayName>("profiles");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
            unit: transition.unit,
            branch_key: None,
        },
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let mut state = assignment
        .originator
        .take()
        .assured("the unit can update the relay rows");
    let read = state.read().clone();
    for (key, row) in held {
        runtime
            .apply_materialized_stream_records(&mut state, &key, [row])
            .await
            .assured("the unit retains the row it starts with");
    }
    let input = RelayBroadcast::with_capacity(nonzero_capacity(2));
    let spec = RelayStateTaskSpec {
        relay,
        unit: transition.unit,
        partitioning: transition.current,
        state,
        parametrizer: Some(transition.parametrizer.clone()),
        receiver: RelayRuntimeFanIn::new(input.new_receiver()),
        transition: Some(transition),
        parked_capacity: 2,
    };
    PreparedUnit {
        spec,
        input,
        read,
        persistence: assignment.persistence,
        schema,
    }
}

struct PreparedHolder {
    domain: DomainName,
    unit: PreparedUnit,
    subject: PartitionClaimSubject,
}

/// Unit 1 holds beta from before a change from four to eight partitions. Beta belongs in unit 5
/// after the change. Gamma stays in unit 1.
async fn prepare_holder(runtime: &Runtime, sibling_value: Option<i64>) -> PreparedHolder {
    let domain = domain("default");
    install_unpaced_test_domain(runtime, &domain);
    let holder = Unit::partition(1);
    let epoch = PartitionEpochNumber::FIRST.next();
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch,
        current: partitioning(8),
        previous: partitioning(4),
        holding: Default::default(),
        unit: holder,
    };
    let mut held = vec![(string_branch_key("tenant", "beta"), relay_row(41, 1))];
    if let Some(value) = sibling_value {
        held.push((string_branch_key("tenant", "gamma"), relay_row(value, 1)));
    }
    let unit = prepare_unit(runtime, &domain, transition, held).await;
    let subject = PartitionClaimSubject {
        domain: domain.clone(),
        entity: NodeRef::new(ModelKind::Relay, &unit.spec.relay),
        epoch,
        holder,
        claimant: Unit::partition(5),
    };
    PreparedHolder {
        domain,
        unit,
        subject,
    }
}

async fn start_holder(runtime: &Runtime, sibling_value: Option<i64>) -> HolderFixture {
    HolderFixture::start(runtime, prepare_holder(runtime, sibling_value).await)
}

/// The lifetime of every branch whose row unit 1 holds from before the change of
/// [`prepare_inherited_holder`].
const FORMER_LIFETIME: u64 = 1;

/// Where the branch of a row that unit 1 holds goes on after the change of
/// [`prepare_inherited_holder`].
#[derive(Clone, Copy)]
enum FormerBranch {
    /// In unit 5, whose partition took it over.
    TakenOver,
    /// In unit 5, whose partition took it over. For an older record, unit 1's partition has begun
    /// the key anew since.
    TakenOverAndBegunAnew,
    /// Nowhere: unit 5's partition took it over, and it has ended there.
    Ended,
    /// Nowhere: unit 5's partition took it over, and it has ended there. For an older record, unit
    /// 1's partition has begun the key anew.
    EndedAndBegunAnew,
    /// In unit 1, whose partition kept it for an older record. For a newer one, unit 5's partition
    /// has begun the key anew.
    Kept,
    /// Still pending in unit 1 with its pre-growth origin; no current-epoch record has settled it.
    Pending,
}

/// Unit 1 of a parametrizer that inherits its partitions, whose number grew from four to eight. It
/// holds a row of value 1 from before the change for each tenant of `held`, whose branch goes on
/// where the table of every partition says.
async fn prepare_inherited_holder(
    runtime: &Runtime,
    held: &[(&str, FormerBranch)],
) -> PreparedHolder {
    let domain = domain("default");
    install_unpaced_test_domain(runtime, &domain);
    let inherited = |count: u16| {
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(
            std::num::NonZeroU16::new(count).assured("the fixture uses positive partition counts"),
        ))
    };
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: PartitionEpochNumber::FIRST.next(),
        current: inherited(8),
        previous: inherited(4),
        holding: Default::default(),
        unit: Unit::partition(1),
    };
    let epoch = transition.epoch;
    let subject = PartitionClaimSubject {
        domain: domain.clone(),
        entity: NodeRef::new(ModelKind::Relay, named::<RelayName>("profiles")),
        epoch,
        holder: transition.unit,
        claimant: Unit::partition(5),
    };
    let begun_anew = EpochLifetimes::of(epoch).first();
    let mut rows = Vec::new();
    let mut named_by_holder = Vec::new();
    let mut named_by_claimant = Vec::new();
    for (name, branch) in held {
        let row = inherited_tenant_key(name, 1, PartitionEpochNumber::FIRST);
        rows.push((Some(row), relay_row(1, 1)));
        let here = inherited_tenant_key(name, 1, epoch);
        let there = inherited_tenant_key(name, 5, epoch);
        match branch {
            FormerBranch::TakenOver => named_by_claimant.push((there, FORMER_LIFETIME)),
            FormerBranch::TakenOverAndBegunAnew => {
                named_by_holder.push((here, begun_anew));
                named_by_claimant.push((there, FORMER_LIFETIME));
            }
            FormerBranch::Ended => {}
            FormerBranch::EndedAndBegunAnew => named_by_holder.push((here, begun_anew)),
            FormerBranch::Kept => {
                named_by_holder.push((here, FORMER_LIFETIME));
                named_by_claimant.push((there, begun_anew));
            }
            FormerBranch::Pending => {
                let pending = inherited_tenant_key(name, 1, PartitionEpochNumber::FIRST);
                named_by_holder.push((pending, FORMER_LIFETIME));
            }
        }
    }
    let mut tables = BTreeMap::from([
        (subject.holder, named_by_holder),
        (subject.claimant, named_by_claimant),
    ]);
    for unit in (0..8).map(Unit::partition) {
        let table = runtime.install_test_branch_partition_of_epoch(
            &domain,
            &transition.parametrizer,
            unit,
            epoch,
            named("node-1"),
        );
        match tables.remove(&unit) {
            Some(branches) => table.replace(1, branches),
            None => table.replace(1, []),
        }
    }
    let unit = prepare_unit(runtime, &domain, transition, rows).await;
    PreparedHolder {
        domain,
        unit,
        subject,
    }
}

/// A planned move captures a holder's rows while the unit is frozen, and the unit's next owner
/// restores them. A row the unit forgot after the capture would be held there again, with nobody
/// left to ask for its end. The frozen unit still gives the row to its claimant, whose own move may
/// wait for it, and forgets its copy only once the freeze ends.
#[nervix_primitives::test]
async fn a_frozen_holder_gives_a_row_away_and_forgets_it_only_once_its_freeze_ends() {
    let budget = Duration::from_secs(30);
    let runtime = Runtime::default();
    let holder = start_holder(&runtime, None).await;
    let beta = string_branch_key("tenant", "beta");
    let forget = || timeout(budget, forget_beta(&holder.task.commands, &holder.subject));
    let entity = holder.subject.entity.in_domain(&holder.subject.domain);
    let freeze = TestUnitFreeze::of(
        &runtime,
        DomainNodeUnitRef::new(entity, holder.subject.holder),
    );

    let released = timeout(
        budget,
        runtime.release_materialized_row(&holder.task.commands, &holder.subject, &beta),
    )
    .await
    .assured("a frozen unit answers a release");
    assert!(
        matches!(released, Ok(PartitionClaimOutcome::Released { .. })),
        "{released:?}"
    );
    let forgotten = forget().await.assured("a frozen unit answers a forget");
    assert!(
        matches!(forgotten, Err(RemoteOperationFailure::NotReady { .. })),
        "a frozen unit is not ready to forget a row"
    );
    assert!(
        holder.read.record(&beta).is_some(),
        "a frozen unit's rows stay as its move captures them"
    );

    // The move is given up, which changes nothing the unit holds. The refused claimant asks again
    // only once what the unit publishes changed.
    let mut published = runtime.inner.partition_holdings.subscribe();
    freeze.lift();
    timeout(budget, published.changed())
        .await
        .assured("the unit publishes its holdings again once its freeze ended")
        .assured("the node keeps the registry of its units' holdings");
    let forgotten = forget().await.assured("the unit answers a forget");
    assert!(forgotten.is_ok(), "the unit takes the forget it refused");
    assert!(holder.read.record(&beta).is_none());
    holder
        .task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .assured("the state task stops");
}

#[nervix_primitives::test]
async fn a_materialized_row_release_waits_for_quiesce_room_beside_other_input_and_commands() {
    let budget = Duration::from_secs(30);
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let runtime = Runtime::with_executor(executor.reporting_waits_to(&waits));
    let holder = start_holder(&runtime, Some(7)).await;

    let memory = executor
        .try_reserve(
            DataKind::Quiesce,
            executor.data_memory().available_bytes(DataKind::Quiesce),
        )
        .assured("the fixture holds the room left beside its resident rows");
    let release = request_beta_release(&runtime, &holder.task.commands, &holder.subject);
    timeout(budget, waits.began())
        .await
        .assured("the holder's release waits for quiesce room");

    holder.submit_gamma().await;
    let missing = string_branch_key("tenant", "lambda");
    let other = timeout(
        budget,
        runtime.release_materialized_row(&holder.task.commands, &holder.subject, &missing),
    )
    .await
    .assured("the holder still answers another request while encoding waits")
    .assured("the holder answers about an absent moved row");
    assert_eq!(other, PartitionClaimOutcome::NotHeld);
    let gamma = string_branch_key("tenant", "gamma");
    // A newer row of a branch that already holds one announces nothing, so the test reads the row
    // until it shows the update.
    timeout(budget, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(current) = holder.read.record(&gamma)
                && current.row.value("value").assured("the row has its schema")
                    == Some(RuntimeValue::I64(73))
            {
                break;
            }
            nervix_primitives::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .assured("the holder updates the sibling row while encoding waits");

    drop(memory);
    let released = timeout(budget, release)
        .await
        .assured("the release completes once quiesce room is available")
        .assured("the request task completes")
        .assured("the holder releases the row");
    assert!(matches!(
        released,
        PartitionClaimOutcome::Released {
            key: ReleasedKey::Row(_),
            ..
        }
    ));
    holder
        .task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .assured("the state task stops");
}

#[nervix_primitives::test]
async fn a_retired_materialized_transition_ends_its_waiting_release() {
    let budget = Duration::from_secs(30);
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let runtime = Runtime::with_executor(executor.reporting_waits_to(&waits));
    let holder = start_holder(&runtime, None).await;
    let memory = executor
        .try_reserve(
            DataKind::Quiesce,
            executor.data_memory().available_bytes(DataKind::Quiesce),
        )
        .assured("the fixture holds the room left beside its resident rows");
    let release = request_beta_release(&runtime, &holder.task.commands, &holder.subject);
    timeout(budget, waits.began())
        .await
        .assured("encoding waits for memory");

    assert!(
        holder
            .task
            .commands
            .send(RelayStateCommand::TransitionRetired)
            .await
            .is_ok()
    );
    let answer = timeout(budget, release)
        .await
        .assured("retirement ends the wait while the pool is still full")
        .assured("the request task joins");
    assert!(matches!(
        answer,
        Err(RemoteOperationFailure::NotReady { .. })
    ));
    drop(memory);
    holder.task.shutdown.send_replace(true);
    timeout(budget, holder.task.task)
        .await
        .assured("the retired state task stops")
        .assured("the state task joins");
}

/// Waits until `done` holds, reading the unit's rows again whenever a branch's row appears in or
/// leaves `read`.
async fn until_rows(read: &MaterializedRelayStateRead, done: impl Fn() -> bool) {
    timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let seen = read.held_branch_changes();
            if done() {
                break;
            }
            read.held_branches_changed_since(seen).await;
        }
    })
    .await
    .assured("the unit's rows reach the expected state");
}

/// Two units of the relay `profiles` on one node, whose parametrizer `by_tenant` grows from one
/// partition to two. The first unit still holds the rows of beta and gamma, which belong to the
/// second unit now.
struct MovingRows {
    runtime: Runtime,
    domain: DomainName,
    revision: Arc<ExecutionRevision>,
    epoch: PartitionEpochNumber,
    /// The unit the rows come from.
    former: RunningUnit,
}

/// One unit of the relay `profiles` whose state task runs.
struct RunningUnit {
    read: MaterializedRelayStateRead,
    input: RelayBroadcast<RelayRecordBatch>,
    schema: Arc<CompiledSchema>,
}

impl RunningUnit {
    /// Sends the unit the next record of `tenant`.
    async fn write(&self, tenant: &str, value: i64) {
        let batch = RelayRecordBatch::single(
            self.schema.clone(),
            string_branch_key("tenant", tenant),
            relay_row(value, 2),
            AckSet::empty(),
        )
        .assured("the next record builds");
        self.input
            .broadcast(batch)
            .await
            .assured("the unit takes the next record");
    }

    fn holds(&self, tenant: &str) -> bool {
        self.value(tenant).is_some()
    }

    fn value(&self, tenant: &str) -> Option<RuntimeValue> {
        self.read
            .record(&string_branch_key("tenant", tenant))?
            .row
            .value("value")
            .assured("the row has the relay's schema")
    }
}

impl MovingRows {
    const FORMER: Unit = Unit::SINGLE;
    const CURRENT: Unit = Unit::partition(1);
    /// The tenants whose rows move.
    const MOVED: [&str; 2] = ["beta", "gamma"];

    /// Runs the first unit until it answers for the rows it holds.
    async fn start() -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let epoch = ParametrizerPartitionEpoch::changed(None, direct(1), direct(2));
        let revision = test_repartitioning_revision(
            &domain,
            &epoch,
            [test_tenant_relay(
                "profiles",
                Some(MaterializedRelayState::LastByTimestamp),
            )],
        );
        install_test_domain_revision(
            &runtime,
            &domain,
            revision.clone(),
            DomainRoutingSnapshot::default(),
        );
        let held =
            Self::MOVED.map(|tenant| (string_branch_key("tenant", tenant), relay_row(41, 1)));
        let former = Self::run(&runtime, &domain, &revision, Self::FORMER, held).await;
        let rows = Self {
            runtime,
            domain,
            revision,
            epoch: epoch.number,
            former,
        };
        rows.until_answers(Self::FORMER).await;
        rows
    }

    /// Asks `unit` for a row that belongs to the other unit now and that it does not hold, and waits
    /// for its answer. A unit takes one step after the other, so it has ended the step it was in and
    /// has done whatever it was asked before.
    async fn until_answers(&self, unit: Unit) {
        let (claimant, absent) = if unit == Self::FORMER {
            (Self::CURRENT, "kappa")
        } else {
            (Self::FORMER, "eta")
        };
        let commands = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test installed the execution")
            .relay_state_tasks
            .get(&RelayUnitRef::new(named("profiles"), unit))
            .assured("each unit runs until the test stops it")
            .commands
            .clone();
        let subject = PartitionClaimSubject {
            domain: self.domain.clone(),
            entity: NodeRef::new(ModelKind::Relay, named::<RelayName>("profiles")),
            epoch: self.epoch,
            holder: unit,
            claimant,
        };
        let answer = self
            .runtime
            .release_materialized_row(&commands, &subject, &string_branch_key("tenant", absent))
            .await
            .assured("a unit answers for a row that belongs to the other one now");
        assert_eq!(answer, PartitionClaimOutcome::NotHeld);
    }

    /// Starts `unit` with the rows `held`, as part of the execution installed for `domain`.
    async fn run(
        runtime: &Runtime,
        domain: &DomainName,
        revision: &ExecutionRevision,
        unit: Unit,
        held: impl IntoIterator<Item = (Option<BranchKey>, RuntimeRow)>,
    ) -> RunningUnit {
        let relay = named::<RelayName>("profiles");
        let node = revision
            .nodes
            .get(&NodeRef::new(ModelKind::Relay, &relay))
            .assured("the revision schedules the relay");
        let transition =
            UnitPartitionTransition::of(node, unit).assured("the relay's partitions are changing");
        let mut prepared = prepare_unit(runtime, domain, transition, held).await;
        // No partition runs beside the units. A unit that followed one would look for it again and
        // again on a timer, which takes no time under Shuttle.
        prepared.spec.parametrizer = None;
        prepared.spec.parked_capacity = 1;
        let task = runtime.spawn_relay_state_task(domain, prepared.spec);
        runtime
            .inner
            .executions
            .get_mut(domain)
            .assured("the test installed the execution")
            .relay_state_tasks
            .insert(RelayUnitRef::new(relay, unit), task);
        RunningUnit {
            read: prepared.read,
            input: prepared.input,
            schema: prepared.schema,
        }
    }

    /// Starts the second unit, which takes over the rows that belong to it now.
    async fn start_current(&self) -> RunningUnit {
        Self::run(
            &self.runtime,
            &self.domain,
            &self.revision,
            Self::CURRENT,
            [],
        )
        .await
    }

    /// Pauses the domain and has this node begin the copy a backup asks it for.
    fn begin_copy(&self) {
        install_test_domain_status(&self.runtime, &self.domain, DomainStatus::Paused);
        self.runtime
            .hold_domain_for_capture(&self.domain)
            .assured("this node has the domain");
    }

    /// Ends the pause, as the backup does once every node ended its copy.
    fn resume(&self) {
        install_test_domain_status(&self.runtime, &self.domain, DomainStatus::Running);
    }

    /// The tenants whose rows move and which `read` finds in its unit.
    #[cfg(feature = "shuttle")]
    fn moved_rows_in(read: &MaterializedRelayStateRead) -> BTreeSet<&'static str> {
        let mut held = BTreeSet::new();
        for tenant in Self::MOVED {
            if read.record(&string_branch_key("tenant", tenant)).is_some() {
                held.insert(tenant);
            }
        }
        held
    }

    /// Lets every task go on until it waits for something the test has not done.
    async fn settle() {
        for _ in 0..256 {
            yield_now().await;
        }
    }

    /// Waits until the relay's part of the change is over, as the leader does: neither unit holds
    /// or takes over a row outside its partition.
    async fn until_every_row_moved(&self) {
        let units = [Self::FORMER, Self::CURRENT].map(|unit| {
            NodeUnitRef::new(
                NodeRef::new(ModelKind::Relay, named::<RelayName>("profiles")),
                unit,
            )
        });
        timeout(
            Duration::from_secs(30),
            self.runtime.settled_partition_holdings(
                &self.domain,
                &named("by_tenant"),
                self.epoch,
                &units,
            ),
        )
        .await
        .assured("the change goes on once the domain runs again, and ends");
    }

    /// Ends `unit`, as its node does when it no longer runs it.
    async fn stop(&self, unit: Unit) {
        let task = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the test installed the execution")
            .relay_state_tasks
            .remove(&RelayUnitRef::new(named("profiles"), unit))
            .assured("each unit runs until the test stops it");
        task.shutdown.send_replace(true);
        timeout(Duration::from_secs(30), task.task)
            .await
            .assured("the state task stops")
            .assured("the state task joins");
    }
}

/// A backup pauses its domain and copies one node beside the other. A row that moves to another
/// unit meanwhile can miss the copy that has already been made of that unit, so the later copy of
/// its former unit must still hold it. The former unit keeps the row until the domain runs again.
#[nervix_primitives::test]
async fn a_row_taken_over_during_a_pause_stays_in_its_former_unit_until_the_domain_runs_again() {
    let rows = MovingRows::start().await;
    rows.begin_copy();
    let current = rows.start_current().await;
    // A record of beta has its row taken over even now. The unit applies the record in the step that
    // brings the row.
    current.write("beta", 42).await;
    until_rows(&current.read, || current.holds("beta")).await;
    rows.until_answers(MovingRows::CURRENT).await;

    MovingRows::settle().await;
    assert!(
        rows.former.holds("beta"),
        "the former unit has forgotten the row"
    );

    rows.resume();
    rows.until_every_row_moved().await;
    assert!(!rows.former.holds("beta"));
    assert_eq!(current.value("beta"), Some(RuntimeValue::I64(42)));
    rows.stop(MovingRows::CURRENT).await;
    rows.stop(MovingRows::FORMER).await;
}

/// A unit that ends during the pause no longer speaks for the row it took over. Whoever runs the
/// unit next may have restored it without the row, and then the former unit holds the only one.
#[nervix_primitives::test]
async fn a_unit_that_ended_during_a_pause_has_no_row_forgotten_afterwards() {
    let rows = MovingRows::start().await;
    rows.begin_copy();
    let current = rows.start_current().await;
    current.write("beta", 42).await;
    until_rows(&current.read, || current.holds("beta")).await;
    rows.stop(MovingRows::CURRENT).await;

    rows.resume();
    MovingRows::settle().await;
    assert!(
        rows.former.holds("beta"),
        "the former unit has forgotten the row"
    );
    rows.stop(MovingRows::FORMER).await;
}

/// While its node makes the copy, a unit takes over no row that no record waits for, so the copies
/// find the rows where they were. The unit takes them over once the domain runs again.
#[nervix_primitives::test]
async fn a_unit_takes_over_no_row_that_no_record_waits_for_while_its_node_copies() {
    let rows = MovingRows::start().await;
    rows.begin_copy();
    let current = rows.start_current().await;
    MovingRows::settle().await;
    for tenant in MovingRows::MOVED {
        assert!(
            !current.holds(tenant),
            "the unit took over a row during the copy"
        );
    }

    rows.resume();
    rows.until_every_row_moved().await;
    for tenant in MovingRows::MOVED {
        assert!(current.holds(tenant));
        assert!(!rows.former.holds(tenant));
    }
    rows.stop(MovingRows::CURRENT).await;
    rows.stop(MovingRows::FORMER).await;
}

/// The second unit takes its rows over while a backup pauses the domain and has the nodes of both
/// units copy them, each in its own time. This node stands for the one of the second unit, so the
/// hold begins with the copy of that unit. A record of beta waits for its row, which therefore
/// moves even during the copy. The first unit is copied beside all that, and once more after beta's
/// row moved and both units have done what they were asked by then. Either copy and the second
/// unit's hold every row between them. Once the domain runs again, the change ends and each row is
/// in its new unit alone.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_row_taken_over_around_a_pause_is_in_one_of_the_two_copies() {
    const MODEL_TASK_JOINS: &str =
        "Shuttle fails the whole execution when a model task panics, so no join observes one";
    nervix_model_harness::shuttle::check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let rows = MovingRows::start().await;
            let current = rows.start_current().await;
            install_test_domain_status(&rows.runtime, &rows.domain, DomainStatus::Paused);
            current.write("beta", 42).await;
            let copies = [
                (MovingRows::FORMER, &rows.former.read),
                (MovingRows::CURRENT, &current.read),
            ]
            .map(|(unit, read)| {
                let runtime = rows.runtime.clone();
                let domain = rows.domain.clone();
                let read = read.clone();
                spawn(async move {
                    let_the_raced_work_go_on().await;
                    if unit == MovingRows::CURRENT {
                        runtime
                            .hold_domain_for_capture(&domain)
                            .assured("this node has the domain");
                    }
                    MovingRows::moved_rows_in(&read)
                })
            });
            until_rows(&current.read, || current.holds("beta")).await;
            rows.until_answers(MovingRows::CURRENT).await;
            rows.until_answers(MovingRows::FORMER).await;
            let [beside, second] = copies;
            let beside = beside.await.assured(MODEL_TASK_JOINS);
            let second = second.await.assured(MODEL_TASK_JOINS);
            let last = MovingRows::moved_rows_in(&rows.former.read);
            for first in [beside, last] {
                for tenant in MovingRows::MOVED {
                    assert!(
                        first.contains(tenant) || second.contains(tenant),
                        "neither copy of the paused domain holds the row"
                    );
                }
            }

            rows.resume();
            rows.until_every_row_moved().await;
            for tenant in MovingRows::MOVED {
                assert!(current.holds(tenant));
                assert!(!rows.former.holds(tenant));
            }
            rows.stop(MovingRows::CURRENT).await;
            rows.stop(MovingRows::FORMER).await;
            // The tasks that the units started end before the model does. Shuttle would drop one in
            // the middle of a step, where it cannot wait for a lock that another task holds.
            MovingRows::settle().await;
        });
    });
}

/// The external partition a key left can still hold older records of it. Once the unit the key left
/// has forgotten the row that another one took over, such a record brings a row of its own there. A
/// claimant that missed the unit's answer asks it to forget the row once more, and that leaves the
/// new row, which has what only the older record says. It still deletes a row it means: one whose
/// key the unit's partition gave away, even if a timer wrote it after the branch had ended there,
/// and one whose key no record has brought back yet.
#[nervix_primitives::test]
async fn a_late_forget_leaves_the_row_an_older_record_brought_back_since_the_claim() {
    let runtime = Runtime::default();
    let prepared = prepare_inherited_holder(
        &runtime,
        &[
            ("renewed", FormerBranch::TakenOverAndBegunAnew),
            ("given_away", FormerBranch::Ended),
            ("awaited", FormerBranch::TakenOverAndBegunAnew),
            ("taken_over", FormerBranch::TakenOver),
        ],
    )
    .await;
    let holder = HolderFixture::start(&runtime, prepared);
    let [renewed, given_away, awaited, taken_over] =
        ["renewed", "given_away", "awaited", "taken_over"].map(inherited_tenant);
    let read = &holder.read;
    holder.forget(&[&renewed]).await;
    assert_eq!(
        value_of(read, &renewed),
        None,
        "only the claimant has the row now"
    );
    for key in [&renewed, &given_away] {
        bring_back(
            key,
            &holder.schema,
            &holder.input,
            &holder.task.commands,
            read,
        )
        .await;
    }

    holder
        .forget(&[&renewed, &given_away, &awaited, &taken_over])
        .await;
    assert_eq!(
        value_of(read, &renewed),
        Some(RuntimeValue::I64(2)),
        "the row an older record brought back stays"
    );
    assert_eq!(
        value_of(read, &given_away),
        None,
        "the row of a key the partition gave away is forgotten, whatever wrote it last"
    );
    assert_eq!(
        value_of(read, &awaited),
        None,
        "until the older record reaches the unit, the row here is the one that was taken over"
    );
    assert_eq!(
        value_of(read, &taken_over),
        None,
        "without an older record, the row here is the one that was taken over"
    );
    holder
        .task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .assured("the state task stops");
}

/// A materialized relay unit deletes the row of a branch its parametrizer partition removes, and
/// only that row; it keeps no list, TTL or limit of its own.
#[nervix_primitives::test]
async fn a_materialized_unit_deletes_the_row_of_the_branch_its_partition_removes() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("profiles");
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        [
            (acme.clone().assured("a concrete key"), 1),
            (beta.clone().assured("a concrete key"), 2),
        ],
    );
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
            unit: Unit::SINGLE,
            branch_key: None,
        },
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let state = assignment
        .originator
        .take()
        .assured("the unit can update the relay rows");
    let read = state.read().clone();
    let input = RelayBroadcast::with_capacity(nonzero_capacity(2));
    let task = runtime.spawn_relay_state_task(
        &domain,
        RelayStateTaskSpec {
            relay,
            unit: Unit::SINGLE,
            partitioning: RelayPartitioning::Whole,
            state,
            parametrizer: Some(named("by_tenant")),
            receiver: RelayRuntimeFanIn::new(input.new_receiver()),
            transition: None,
            parked_capacity: 2,
        },
    );
    for (key, value) in [(&acme, 1), (&beta, 2)] {
        input
            .broadcast(
                RelayRecordBatch::single(
                    schema.clone(),
                    key.clone(),
                    relay_row(value, value),
                    AckSet::empty(),
                )
                .assured("the row builds"),
            )
            .await
            .assured("the state task takes the row");
    }
    until_rows(&read, || {
        read.record(&acme).is_some() && read.record(&beta).is_some()
    })
    .await;

    partition.publish(
        2,
        [(
            acme.clone().assured("a concrete key"),
            1,
            nervix_interconnect::BranchDecisionKind::Remove,
        )],
    );

    until_rows(&read, || read.record(&acme).is_none()).await;
    assert!(
        read.record(&beta).is_some(),
        "the partition's other branch keeps its row"
    );
    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .assured("the state task stops");
}

/// What the state task of the relay's one unit runs with, outside a partition transition.
fn whole_relay_run(
    runtime: &Runtime,
    domain: &DomainName,
    relay: RelayName,
    state: MaterializedRelayStateOriginator,
) -> RelayStateRun {
    let unit = NodeUnitRef::new(NodeRef::new(ModelKind::Relay, &relay), Unit::SINGLE);
    let frozen = DomainNodeUnitRef::new(unit.node.in_domain(domain), unit.unit);
    RelayStateRun {
        runtime: runtime.clone(),
        domain: domain.clone(),
        relay,
        unit: Unit::SINGLE,
        partitioning: RelayPartitioning::Whole,
        state,
        parametrizer: Some(named("by_tenant")),
        moves: None,
        lists: ListConfirmations::of_empty_unit(),
        freeze: OwnershipHandoffFreezeWatch::for_unit(runtime, frozen),
        counters: runtime.unit_quiesce_counters(domain, unit),
        sought: None,
    }
}

/// This node's assignment to the rows of `relay`'s one unit, which are empty.
#[cfg(feature = "shuttle")]
fn whole_relay_assignment(
    runtime: &Runtime,
    domain: &DomainName,
    relay: &RelayName,
    schema: &CompiledSchema,
) -> MaterializedRelayStateAssignment {
    runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(relay),
            unit: Unit::SINGLE,
            branch_key: None,
        },
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    )
}

/// The partition removes acme while a batch of acme reaches its materialized relay unit, which
/// already holds acme's row. Whichever comes first, once the unit has followed the removal it holds
/// no row of acme: a write taken before the removal is deleted with the branch, and a write taken
/// after it changes a row the unit then deletes.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_materialized_relay_keeps_no_row_of_a_branch_its_partition_removed() {
    nervix_model_harness::shuttle::check_dfs(
        || {
            shuttle::future::block_on(async {
                let runtime = Runtime::default();
                let domain = domain("default");
                install_unpaced_test_domain(&runtime, &domain);
                let relay = named::<RelayName>("profiles");
                let acme = string_branch_key("tenant", "acme");
                let concrete = acme.clone().assured("a concrete key");
                let partition = runtime.install_test_branch_partition(
                    &domain,
                    &named("by_tenant"),
                    Unit::SINGLE,
                    named("node-1"),
                    [(concrete.clone(), 1)],
                );
                let schema = test_schema(&[("value", ParseAsType::I64)]);
                let mut assignment = whole_relay_assignment(&runtime, &domain, &relay, &schema);
                let mut state = assignment
                    .originator
                    .take()
                    .assured("the unit can update the relay rows");
                runtime
                    .apply_materialized_stream_records(&mut state, &acme, [relay_row(1, 1)])
                    .await
                    .assured("the unit holds acme's row");
                let read = state.read().clone();
                let mut changes = runtime
                    .branch_partition_changes(&domain, &named("by_tenant"), Unit::SINGLE)
                    .assured("the test partition is installed");
                let mut run = whole_relay_run(&runtime, &domain, relay, state);
                let remover = nervix_primitives::task::spawn(async move {
                    partition.publish(
                        2,
                        [(concrete, 1, nervix_interconnect::BranchDecisionKind::Remove)],
                    );
                });
                let batch = RelayRecordBatch::single(
                    schema.clone(),
                    acme.clone(),
                    relay_row(2, 2),
                    AckSet::empty(),
                )
                .assured("the row builds");
                assert!(run.apply(batch).await.is_continue());
                remover
                    .await
                    .assured("Shuttle fails the execution when a model task panics");
                changes
                    .changed()
                    .await
                    .assured("the partition publishes the removal");
                assert!(run.follow_partition().is_continue());
                assert!(
                    read.record(&acme).is_none(),
                    "the unit holds no row of a branch its partition removed"
                );
            });
        },
        Some(256),
    );
}

/// The partition's owner is out of reach, and this node has not heard that beta began. The relay's
/// unit keeps beta's first row in any case. Whoever finds that row finds that the node lists no
/// branches by its table, until the owner's next table settles it and names beta.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_kept_row_is_never_found_beside_a_table_that_lacks_its_branch() {
    const MODEL_TASK_JOINS: &str =
        "Shuttle fails the whole execution when a model task panics, so no join observes one";
    nervix_model_harness::shuttle::check_interleavings(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain("default");
            install_unpaced_test_domain(&runtime, &domain);
            let relay = named::<RelayName>("profiles");
            let beta = string_branch_key("tenant", "beta");
            let concrete = beta.clone().assured("a concrete key");
            let partition = runtime.install_test_branch_partition(
                &domain,
                &named("by_tenant"),
                Unit::SINGLE,
                named("node-2"),
                [],
            );
            let schema = test_schema(&[("value", ParseAsType::I64)]);
            let mut assignment = whole_relay_assignment(&runtime, &domain, &relay, &schema);
            let state = assignment
                .originator
                .take()
                .assured("the unit can update the relay rows");
            let read = state.read().clone();
            let reader = spawn({
                let runtime = runtime.clone();
                let domain = domain.clone();
                let read = read.clone();
                let beta = beta.clone();
                async move {
                    loop {
                        nervix_primitives::task::consume_budget().await;
                        let seen = read.held_branch_changes();
                        if read.record(&beta).is_some() {
                            break;
                        }
                        read.held_branches_changed_since(seen).await;
                    }
                    let by_tenant = named("by_tenant");
                    let listed = runtime.settled_branch_table(&domain, &by_tenant, Unit::SINGLE);
                    assert!(
                        listed.is_err(),
                        "the unit holds a row of a branch that the node's table leaves out"
                    );
                    // The owner's table comes only now. An owner that ran beside the unit would
                    // nearly always have sent it before the row is stored.
                    let branches = [(concrete.clone(), 1)];
                    partition.receive_complete_table(2, branches).await;
                    let table = runtime
                        .settled_branch_table(&domain, &by_tenant, Unit::SINGLE)
                        .assured("the owner's table answers what the unit asked before it came");
                    assert!(table.entry(&concrete).is_some());
                }
            });
            let batch = RelayRecordBatch::single(
                schema.clone(),
                beta.clone(),
                relay_row(1, 1),
                AckSet::empty(),
            )
            .assured("the row builds");
            let mut run = whole_relay_run(&runtime, &domain, relay, state);
            assert!(run.apply(batch).await.is_continue());
            assert!(
                read.record(&beta).is_some(),
                "the unit keeps the row of a branch it cannot ask the owner about"
            );
            reader.await.assured(MODEL_TASK_JOINS);
        });
    });
}

/// A record of acme reaches its materialized relay unit on a node whose list lacks acme, because
/// the node was out of reach as the branch began. The unit has the list's owner confirm the list,
/// and the owner brings the present one, which names acme. The unit compares its rows meanwhile, as
/// it does whenever there is news of any branch. It can read the list that lacks acme just before
/// the owner answers. The answer vouches for the present list alone, so the row stays.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_materialized_relay_deletes_no_row_by_a_list_it_read_before_its_owner_answered() {
    nervix_model_harness::shuttle::check_interleavings(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain("default");
            install_unpaced_test_domain(&runtime, &domain);
            let relay = named::<RelayName>("profiles");
            let acme = string_branch_key("tenant", "acme");
            let concrete = acme.clone().assured("a concrete key");
            let partition = runtime.install_test_branch_partition(
                &domain,
                &named("by_tenant"),
                Unit::SINGLE,
                named("node-2"),
                [],
            );
            let schema = test_schema(&[("value", ParseAsType::I64)]);
            let mut assignment = whole_relay_assignment(&runtime, &domain, &relay, &schema);
            let state = assignment
                .originator
                .take()
                .assured("the unit can update the relay rows");
            let read = state.read().clone();
            let mut run = whole_relay_run(&runtime, &domain, relay, state);
            let batch =
                RelayRecordBatch::single(schema, acme.clone(), relay_row(1, 1), AckSet::empty())
                    .assured("the row builds");
            assert!(run.apply(batch).await.is_continue());
            run.confirm_lists_for_unlisted_rows();
            let answer = spawn(async move {
                partition.until_asked().await;
                partition.receive_complete_table(2, [(concrete, 1)]).await;
            });

            for _ in 0..3 {
                assert!(run.follow_partition().is_continue());
                assert!(
                    read.record(&acme).is_some(),
                    "the unit holds the row of a branch that goes on"
                );
                yield_now().await;
            }
            answer
                .await
                .assured("Shuttle fails the execution when a model task panics");
            while !run.lists.is_settled() {
                nervix_primitives::task::consume_budget().await;
                run.lists.progressed().await;
            }
            assert!(run.follow_partition().is_continue());
            assert!(
                read.record(&acme).is_some(),
                "the list its owner confirmed names the branch"
            );
        });
    });
}

/// A materialized relay unit that cannot read its partition's table keeps every row and takes every
/// write: only the table can remove a branch, so an unreadable table authorizes no deletion, and a
/// partition owner nobody can reach never costs a value.
#[nervix_primitives::test]
async fn a_materialized_relay_keeps_its_rows_while_its_partition_table_cannot_be_read() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("profiles");
    let acme = string_branch_key("tenant", "acme");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
            unit: Unit::SINGLE,
            branch_key: None,
        },
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let state = assignment
        .originator
        .take()
        .expect("the unit can update the relay rows");
    let read = state.read().clone();
    let mut run = whole_relay_run(&runtime, &domain, relay, state);
    let batch = RelayRecordBatch::single(schema, acme.clone(), relay_row(1, 1), AckSet::empty())
        .expect("the row builds");

    assert!(run.apply(batch).await.is_continue());
    assert!(
        read.record(&acme).is_some(),
        "a write the partition's table cannot confirm or deny is kept"
    );
    assert!(run.follow_partition().is_continue());
    assert!(
        read.record(&acme).is_some(),
        "an unreadable table authorizes no deletion"
    );
}
