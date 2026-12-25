//! Which of the rows a materialized relay unit starts with it deletes on a node whose table of
//! branches can be outdated.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a unit that goes on with rows of branches while its partition is owned by
//!   another node: what it keeps until that owner confirmed the table, what it deletes then, and
//!   from when on nobody lists its branches by a table that is not confirmed.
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
        let acme = string_branch_key("tenant", "acme");
        let beta = string_branch_key("tenant", "beta");
        let partition = runtime.install_test_branch_partition(
            &domain,
            &named("by_tenant"),
            Unit::SINGLE,
            owner.node.clone(),
            [(acme.clone().assured("a concrete key"), 1)],
        );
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

    /// Starts the unit with the rows of `state`.
    fn start(&self, state: MaterializedRelayStateOriginator) -> RelayStateTask {
        self.runtime.spawn_relay_state_task(
            &self.domain,
            RelayStateTaskSpec {
                relay: profiles(),
                unit: Unit::SINGLE,
                partitioning: RelayPartitioning::Whole,
                state,
                parametrizer: Some(named("by_tenant")),
                receiver: RelayRuntimeFanIn::new(self.input.new_receiver()),
                transition: None,
                parked_capacity: 2,
            },
        )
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

/// Whenever the unit compares its rows with the table, as it does again and again while the
/// partition count changes, a table nobody confirmed deletes none of them. One can lack `beta` only
/// because the node was out of reach as the branch began. The owner's complete table is the present
/// one, so the unit goes by it from its arrival on.
#[nervix_primitives::test]
async fn a_materialized_unit_deletes_no_row_by_a_table_its_owner_has_not_confirmed() {
    let (node, state) = ReturnedNode::new().await;
    let mut run = whole_relay_run(&node.runtime, &node.domain, profiles(), state);
    let confirmation = ListConfirmation::ask(
        &node.runtime,
        &node.domain,
        &named("by_tenant"),
        Unit::SINGLE,
        None,
    );

    assert!(run.follow_partition(&confirmation).is_continue());
    assert!(node.holds_acme() && node.holds_beta());
    node.hear_that_acme_ended();
    assert!(run.follow_partition(&confirmation).is_continue());
    assert!(node.holds_acme() && node.holds_beta());

    node.receive_the_present_table().await;
    assert!(run.follow_partition(&confirmation).is_continue());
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
    let task = node.start(state);
    node.owner.until_asked_about_its_table().await;
    assert!(node.holds_acme() && node.holds_beta());

    node.owner.confirm_table();
    until_rows(&node.read, || !node.holds_acme()).await;
    assert!(
        node.holds_beta(),
        "the branch that began meanwhile keeps its row"
    );
    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .assured("the state task stops");
}

/// The table of this node lacks `beta`, whose row the unit has. A read can find the unit before its
/// task ran for the first time. It would leave the row out if it went by the table then, so the
/// table waits for the owner's word from the moment the unit is there.
#[nervix_primitives::test]
async fn nobody_lists_branches_by_an_unconfirmed_table_once_the_unit_is_there() {
    let (node, state) = ReturnedNode::new().await;
    assert!(node.listed().is_some(), "no unit goes on with rows yet");
    let task = node.start(state);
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
