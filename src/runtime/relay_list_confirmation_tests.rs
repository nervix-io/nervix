//! Which rows a materialized relay unit deletes on a node whose table of branches can be outdated:
//! of those it starts with, and of those it takes while the table's owner is out of reach. And that
//! a unit beside its partition's owner deletes those of ended branches as well.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a unit that has rows of branches while a partition is owned by another
//!   node: what it keeps until that owner confirmed the table, what it deletes then or once it
//!   needs that table no more, and from when on nobody lists its branches by a table that is not
//!   confirmed.
//! - **Depends on.** The relay state task and its fixtures, and a partition's owner on another node
//!   that answers only when a test has it do so.
//! - **Must not know.** How an owner finds out what a node missed, or how the rows reached the node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::BranchDecisionKind;

use super::{materialized_state::MaterializedRelayStatePersistence, *};
use crate::runtime::{
    parametrizer_partition::{BranchTableView, TestBranchPartition},
    test_fixtures::SilentOwner,
};

/// A node that was out of reach while its partition ended `acme` and began `beta`. It holds a row
/// of the relay `profiles` for both since, and its table still names only `acme`.
struct ReturnedNode {
    runtime: Runtime,
    domain: DomainName,
    owner: SilentOwner,
    partition: TestBranchPartition,
    acme: Option<BranchKey>,
    beta: Option<BranchKey>,
    read: MaterializedRelayStateRead,
    /// The unit's input. A unit whose input ends stops before it asks anybody anything.
    input: RelayBroadcast<RelayRecordBatch>,
    /// Kept so that the unit's rows stay assigned to this node for as long as the test runs.
    _persistence: MaterializedRelayStatePersistence,
}

impl ReturnedNode {
    /// The node, and the rows its unit starts with.
    async fn new() -> (Self, MaterializedRelayStateOriginator) {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let owner = SilentOwner::beside(&runtime).await;
        let acme = string_branch_key("tenant", "acme").assured("a concrete key");
        let partition = runtime.install_test_branch_partition(
            &domain,
            &named("by_tenant"),
            Unit::SINGLE,
            owner.node.clone(),
            [(acme, 1)],
        );
        Self::with_rows(runtime, domain, owner, partition).await
    }

    /// The same node, except that it owns the partition itself and that both branches are there.
    async fn owning_its_partition() -> (Self, MaterializedRelayStateOriginator) {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let owner = SilentOwner::beside(&runtime).await;
        let partition = runtime.install_test_owned_branch_partition(
            &domain,
            &named("by_tenant"),
            Unit::SINGLE,
            named("node-1"),
        );
        for name in ["acme", "beta"] {
            let key = string_branch_key("tenant", name).assured("a concrete key");
            partition.place(&key, Timestamp::from_unix_nanos(1)).await;
        }
        Self::with_rows(runtime, domain, owner, partition).await
    }

    /// The node with its `partition`, and with a row for `acme` and one for `beta`.
    async fn with_rows(
        runtime: Runtime,
        domain: DomainName,
        owner: SilentOwner,
        partition: TestBranchPartition,
    ) -> (Self, MaterializedRelayStateOriginator) {
        let acme = string_branch_key("tenant", "acme");
        let beta = string_branch_key("tenant", "beta");
        let mut assignment = runtime.replicated_materialized_stream_state(
            RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: domain.clone(),
                state: RuntimeState::MaterializedRelay {
                    schema: SchemaFingerprint::from_digest([7; 32]),
                },
                kind: ModelKind::Relay,
                identifier: ModelName::from(&profiles()),
                unit: Unit::SINGLE,
                branch_key: None,
            },
            value_schema().arrow_schema(),
            None,
            Vec::new(),
            None,
        );
        let mut state = assignment
            .originator
            .take()
            .assured("the unit can update the relay rows");
        for (key, value) in [(&acme, 1), (&beta, 2)] {
            runtime
                .apply_materialized_stream_records(&mut state, key, [relay_row(value, value)])
                .await
                .assured("the unit retains the row it starts with");
        }
        let node = Self {
            runtime,
            domain,
            owner,
            partition,
            acme,
            beta,
            read: state.read().clone(),
            input: RelayBroadcast::with_capacity(nonzero_capacity(2)),
            _persistence: assignment.persistence,
        };
        (node, state)
    }

    /// The table by which this node lists the partition's branches, once it may.
    fn listed(&self) -> Option<StdArc<BranchTableView>> {
        self.runtime
            .settled_branch_table(&self.domain, &named("by_tenant"), Unit::SINGLE)
            .ok()
    }

    /// The news that `acme` ended reaches this node late. The news that `beta` began does not.
    fn hear_that_acme_ended(&self) {
        let acme = self.acme.clone().assured("a concrete key");
        self.partition
            .publish(2, [(acme, 1, BranchDecisionKind::Remove)]);
    }

    /// The partition's owner sends this node its complete table.
    async fn receive_the_present_table(&self) {
        let beta = self.beta.clone().assured("a concrete key");
        self.partition.receive_complete_table(9, [(beta, 2)]).await;
    }

    /// Starts the unit with the rows of `state`, in `transition` if the partition count changes.
    fn start(
        &self,
        state: MaterializedRelayStateOriginator,
        transition: Option<UnitPartitionTransition>,
    ) -> RelayStateTask {
        self.runtime.spawn_relay_state_task(
            &self.domain,
            RelayStateTaskSpec {
                relay: profiles(),
                unit: Unit::SINGLE,
                partitioning: RelayPartitioning::Whole,
                state,
                parametrizer: Some(named("by_tenant")),
                receiver: RelayRuntimeFanIn::new(self.input.new_receiver()),
                transition,
                parked_capacity: 2,
            },
        )
    }

    /// The unit's part in a change that gives it the branches of two partitions. This node owns
    /// those two, and neither has a branch any more.
    fn begin_change(&self) -> UnitPartitionTransition {
        self.begin_change_from(|former| {
            self.runtime.install_test_owned_branch_partition(
                &self.domain,
                &named("by_tenant"),
                former,
                named("node-1"),
            )
        })
    }

    /// The same change, except that the other node owns the two.
    fn begin_change_beside_former_owner(&self) -> UnitPartitionTransition {
        self.begin_change_from(|former| {
            self.runtime.install_test_branch_partition(
                &self.domain,
                &named("by_tenant"),
                former,
                self.owner.node.clone(),
                [],
            )
        })
    }

    fn begin_change_from(
        &self,
        install: impl Fn(Unit) -> TestBranchPartition,
    ) -> UnitPartitionTransition {
        let transition = shrinking();
        for number in [0, 1] {
            install(Unit::partition(number)).enter_transition(&self.runtime, &transition);
        }
        self.partition.enter_transition(&self.runtime, &transition);
        transition
    }

    /// The unit that runs as `task` takes a row for `tenant` in the way `arrival` says.
    async fn take(&self, task: &RelayStateTask, tenant: &str, value: i64, arrival: Arrival) {
        let key = string_branch_key("tenant", tenant);
        let branch = key.clone().assured("a concrete key");
        let row = relay_row(value, value);
        let progress = match arrival {
            Arrival::Record => {
                self.send(&key, row).await;
                None
            }
            Arrival::RecordInChange => {
                let work = self.runtime.unit_quiesce_counters(
                    &self.domain,
                    NodeUnitRef::new(NodeRef::new(ModelKind::Relay, profiles()), Unit::SINGLE),
                );
                until(|| work.outstanding_work() == 0).await;
                self.send(&key, row).await;
                until(|| work.outstanding_work() != 0).await;
                // No other unit runs here that could answer where the row is.
                Some(RowClaimProgress::Located {
                    key: branch,
                    result: Ok(Some(crate::runtime::partition_claims::LocatedKey::only_in(
                        Unit::SINGLE,
                    ))),
                })
            }
            Arrival::Claimed => Some(RowClaimProgress::Claimed {
                key: branch,
                copies: crate::runtime::partition_claims::LocatedKey::only_in(Unit::partition(1)),
                result: Ok(Some(TakenRow {
                    row,
                    start: holder_start(1),
                })),
            }),
        };
        if let Some(progress) = progress {
            let taken = task
                .commands
                .send(RelayStateCommand::PartitionClaim(progress))
                .await;
            assert!(taken.is_ok(), "the unit takes the progress of its claims");
        }
        until_rows(&self.read, || self.holds(tenant)).await;
    }

    /// Sends the unit a record of `key`.
    async fn send(&self, key: &Option<BranchKey>, row: RuntimeRow) {
        let batch = RelayRecordBatch::single(value_schema(), key.clone(), row, AckSet::empty())
            .assured("the record builds");
        self.input
            .broadcast(batch)
            .await
            .assured("the unit takes its input");
    }

    fn holds(&self, tenant: &str) -> bool {
        self.read
            .record(&string_branch_key("tenant", tenant))
            .is_some()
    }

    fn holds_acme(&self) -> bool {
        self.read.record(&self.acme).is_some()
    }

    fn holds_beta(&self) -> bool {
        self.read.record(&self.beta).is_some()
    }
}

fn profiles() -> RelayName {
    named("profiles")
}

fn value_schema() -> Arc<CompiledSchema> {
    test_schema(&[("value", ParseAsType::I64)])
}

/// The part of a relay's one unit in the change that gives it the branches of two partitions.
fn shrinking() -> UnitPartitionTransition {
    let inherited =
        |count| RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(count));
    UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: PartitionEpochNumber::FIRST,
        current: inherited(nonzero_ext::nonzero!(1u16)),
        previous: inherited(nonzero_ext::nonzero!(2u16)),
        holding: Default::default(),
        unit: Unit::SINGLE,
    }
}

/// Waits until `done` holds.
async fn until(done: impl Fn() -> bool) {
    timeout(Duration::from_secs(30), async {
        while !done() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the unit gets there");
}

async fn stop(task: RelayStateTask) {
    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .assured("the state task stops");
}

/// How a unit comes to the row of a branch.
#[derive(Debug, Clone, Copy)]
enum Arrival {
    /// With a record of the branch.
    Record,
    /// With one that waited until the unit knew, as the partition count changes, that no other unit
    /// has the row.
    RecordInChange,
    /// From the unit that had the branch before the partition count changed.
    Claimed,
}

/// Whenever the unit compares its rows with the table, as it does again and again while the
/// partition count changes, a table nobody confirmed deletes none of them. One can lack `beta` only
/// because the node was out of reach as the branch began. The owner's complete table is the present
/// one, so the unit goes by it from its arrival on.
#[nervix_primitives::test]
async fn a_materialized_unit_deletes_no_row_by_a_table_its_owner_has_not_confirmed() {
    let (node, state) = ReturnedNode::new().await;
    let mut run = whole_relay_run(&node.runtime, &node.domain, profiles(), state);
    let confirmation = run.ask_owners();
    run.lists.open_with(confirmation);

    assert!(run.follow_partition().is_continue());
    assert!(node.holds_acme() && node.holds_beta());
    node.hear_that_acme_ended();
    assert!(run.follow_partition().is_continue());
    assert!(node.holds_acme() && node.holds_beta());

    node.receive_the_present_table().await;
    assert!(run.follow_partition().is_continue());
    assert!(
        !node.holds_acme(),
        "the row of a branch that ended meanwhile goes with it"
    );
    assert!(
        node.holds_beta(),
        "the branch that began meanwhile keeps its row"
    );
}

/// The return of a node brings it the present table at once, so the table can be in place before
/// the unit starts there. Nothing announces to the unit then that `acme` ended. It finds out as the
/// owner confirms the table.
#[nervix_primitives::test]
async fn a_materialized_unit_deletes_the_row_of_a_branch_that_ended_before_it_started() {
    let (mut node, state) = ReturnedNode::new().await;
    node.receive_the_present_table().await;
    let task = node.start(state, None);
    node.owner.until_asked_about_its_table().await;
    assert!(node.holds_acme() && node.holds_beta());

    node.owner.confirm_table();
    until_rows(&node.read, || !node.holds_acme()).await;
    assert!(
        node.holds_beta(),
        "the branch that began meanwhile keeps its row"
    );
    stop(task).await;
}

/// While the partition count changed, the unit claimed the row of `beta`, and the node was out of
/// reach as the unit's partition took that branch over. The unit goes by this partition's table alone
/// once the change has ended, and that lacks `beta`. So the owner has to confirm it anew.
#[nervix_primitives::test]
async fn a_materialized_unit_deletes_no_claimed_row_once_the_partition_count_has_changed() {
    let (mut node, state) = ReturnedNode::new().await;
    let task = node.start(state, Some(shrinking()));
    node.owner.until_asked_about_its_table().await;
    node.owner.confirm_table();
    node.partition.until_answered().await;
    node.owner.fall_silent();
    let asked = node.owner.times_asked_about_its_table();

    task.commands
        .send(RelayStateCommand::TransitionRetired)
        .await
        .assured("the unit takes its commands for as long as it runs");
    node.hear_that_acme_ended();
    node.owner
        .until_asked_about_its_table_times(asked + 1)
        .await;
    assert!(node.holds_acme() && node.holds_beta());

    node.receive_the_present_table().await;
    until_rows(&node.read, || !node.holds_acme()).await;
    assert!(
        node.holds_beta(),
        "the branch that the partition took over keeps its row"
    );
    stop(task).await;
}

/// The unit runs beside the owner of its partition. As `acme` ends there, the owner of the former
/// partitions has yet to answer the unit's first question, so the unit compares no row with any
/// table. Nobody has to confirm anything once the change is over, since the unit goes by the table of
/// its own partition alone. So it does that by itself.
#[nervix_primitives::test]
async fn a_materialized_unit_beside_its_partitions_owner_deletes_the_row_as_the_change_ends() {
    let (mut node, state) = ReturnedNode::owning_its_partition().await;
    let task = node.start(state, Some(node.begin_change_beside_former_owner()));
    node.owner.until_asked_about_its_table().await;
    let acme = node.acme.clone().assured("a concrete key");
    let listed = node.partition.service.view.load().entry(&acme);
    let lifetime = listed.assured("the partition has the branch").incarnation;
    node.partition
        .publish(9, [(acme, lifetime, BranchDecisionKind::Remove)]);

    task.commands
        .send(RelayStateCommand::TransitionRetired)
        .await
        .assured("the unit takes its commands for as long as it runs");
    until_rows(&node.read, || !node.holds_acme()).await;
    assert!(node.holds_beta(), "the branch that goes on keeps its row");
    stop(task).await;
}

/// While the owner of the unit's partition is out of reach, nobody can say whether the partition
/// has the branch of a row the unit takes. News the owner sent before arrives late, and does not say
/// either: the branch can have begun since. So the row stays until the owner is back, whose table
/// tells a branch that goes on from one that ended meanwhile.
async fn a_row_that_no_list_names_waits_for_the_owner(arrival: Arrival) {
    let (mut node, state) = ReturnedNode::new().await;
    let transition = match arrival {
        Arrival::Record => None,
        Arrival::RecordInChange | Arrival::Claimed => Some(node.begin_change()),
    };
    let task = node.start(state, transition);
    node.owner.until_asked_about_its_table().await;
    node.receive_the_present_table().await;
    node.owner.confirm_table();
    until_rows(&node.read, || !node.holds_acme()).await;
    assert!(node.holds_beta());

    node.owner.leave();
    node.take(&task, "gamma", 3, arrival).await;
    node.take(&task, "delta", 4, arrival).await;
    let beta = node.beta.clone().assured("a concrete key");
    node.partition
        .publish(10, [(beta, 2, BranchDecisionKind::Remove)]);
    until_rows(&node.read, || !node.holds_beta()).await;
    assert!(
        node.holds("gamma") && node.holds("delta"),
        "both branches can have begun after the owner said so"
    );

    let gamma = string_branch_key("tenant", "gamma").assured("a concrete key");
    node.partition
        .receive_complete_table(12, [(gamma, 3)])
        .await;
    node.owner.come_back();
    until_rows(&node.read, || !node.holds("delta")).await;
    assert!(node.holds("gamma"), "the branch that goes on keeps its row");
    stop(task).await;
}

#[nervix_primitives::test]
async fn a_row_a_record_wrote_while_the_owner_was_away_waits_for_the_owner() {
    a_row_that_no_list_names_waits_for_the_owner(Arrival::Record).await;
}

#[nervix_primitives::test]
async fn a_row_a_record_wrote_as_the_count_changed_waits_for_the_owner() {
    a_row_that_no_list_names_waits_for_the_owner(Arrival::RecordInChange).await;
}

#[nervix_primitives::test]
async fn a_row_claimed_while_the_owner_was_away_waits_for_the_owner() {
    a_row_that_no_list_names_waits_for_the_owner(Arrival::Claimed).await;
}

/// The table of this node lacks `beta`, whose row the unit has. A read can find the unit before its
/// task ran for the first time. It would leave the row out if it went by the table then, so the
/// table waits for the owner's word from the moment the unit is there.
#[nervix_primitives::test]
async fn nobody_lists_branches_by_an_unconfirmed_table_once_the_unit_is_there() {
    let (node, state) = ReturnedNode::new().await;
    assert!(node.listed().is_some(), "no unit goes on with rows yet");
    let task = node.start(state, None);
    assert!(
        node.listed().is_none(),
        "the unit is there, and its task has not run yet"
    );

    node.receive_the_present_table().await;
    let listed = node.listed().assured("the table is the owner's");
    let beta = node.beta.as_ref().assured("a concrete key");
    assert!(listed.entry(beta).is_some());
    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .assured("the state task stops");
}
