//! Which of its restored branches a processor unit ends on a node whose list of branches can be
//! outdated.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a unit that goes on from copies while its partition is owned by another
//!   node: what it keeps until that owner confirmed the list, what it ends then, and that a unit
//!   without restored branches asks for nothing.
//! - **Depends on.** The window fixture of the processor restore tests, the production unit loop,
//!   and a partition's owner on another node that answers only when a test has it do so.
//! - **Must not know.** How an owner finds out what a node missed, or how a copy reached the node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::BranchDecisionKind;

use super::*;

/// The lifetime of the branch of `acme`, which ended while this node was out of reach.
const ENDED: u64 = 3;

/// The lifetime of the branch of `beta`, which began while this node was out of reach.
const BEGAN: u64 = 4;

/// A node that was out of reach while its partition ended `acme` and began `beta`. It holds the
/// windows of both since, and its list still names only `acme`.
struct ReturnedNode {
    fixture: OpenWindowFixture,
    runtime: Runtime,
    domain: DomainName,
    owner: SilentOwner,
    partition: TestBranchPartition,
    acme: Option<BranchKey>,
    beta: Option<BranchKey>,
    /// Kept so that the state store stays in place for as long as the test runs.
    _directory: tempfile::TempDir,
}

impl ReturnedNode {
    async fn new(fixture: OpenWindowFixture) -> Self {
        let directory = tempfile::tempdir().expect("the state directory opens");
        let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
        let owner = SilentOwner::beside(&runtime).await;
        schedule_parametrizer(&runtime, &domain);
        let acme = string_branch_key("tenant", "acme");
        let beta = string_branch_key("tenant", "beta");
        fixture
            .store_checkpoints(
                &runtime,
                &domain,
                5,
                &[
                    OpenBranch {
                        key: acme.clone(),
                        incarnation: ENDED,
                        latency: 10,
                    },
                    OpenBranch {
                        key: beta.clone(),
                        incarnation: BEGAN,
                        latency: 100,
                    },
                ],
            )
            .await;
        let partition = runtime.install_test_branch_partition(
            &domain,
            &named("by_tenant"),
            Unit::SINGLE,
            owner.node.clone(),
            [(acme.clone().expect("acme is a concrete key"), ENDED)],
        );
        Self {
            fixture,
            runtime,
            domain,
            owner,
            partition,
            acme,
            beta,
            _directory: directory,
        }
    }

    /// The news that `acme` ended reaches this node late. The news that `beta` began does not.
    fn hear_that_acme_ended(&self) {
        let acme = self.acme.clone().expect("acme is a concrete key");
        self.partition
            .publish(2, [(acme, ENDED, BranchDecisionKind::Remove)]);
    }

    /// The partition's owner sends this node its complete list.
    async fn receive_the_present_list(&self) {
        let beta = self.beta.clone().expect("beta is a concrete key");
        self.partition
            .receive_complete_table(9, [(beta, BEGAN)])
            .await;
    }

    /// Waits until `processor` ended `acme`, whose row is lost, and goes on with `beta` and its row.
    async fn until_acme_alone_ended(&self, processor: &RunningProcessor) {
        processor.until_it_runs(&[(self.beta.clone(), BEGAN)]).await;
        assert_eq!(
            self.lost_branches(),
            Some(1),
            "the branch that ended while the node was away ends here too"
        );
        assert_eq!(
            self.window_of_beta().await,
            Some(vec![100]),
            "the branch that began meanwhile keeps its row"
        );
    }

    fn lost_branches(&self) -> Option<u64> {
        window_counter(&self.runtime, "nervix_window_lost_branches_total")
    }

    /// The latencies of the rows in the window of `beta`.
    async fn window_of_beta(&self) -> Option<Vec<i64>> {
        self.fixture
            .published_latencies(&self.runtime, &self.domain, &self.beta, BEGAN)
            .await
    }
}

/// The node's own list says the opposite of what its partition decided, and nothing on the node
/// tells. So the unit ends neither window by it, nor by what the late news of one change makes of
/// it. The owner's complete list is the present one. By that the unit ends `acme`, and `beta` goes
/// on.
#[nervix_primitives::test]
async fn a_promoted_window_unit_goes_by_the_list_its_partitions_owner_sends() {
    let mut node = ReturnedNode::new(OpenWindowFixture::promoted()).await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = node
        .fixture
        .start(&node.runtime, &node.domain, &input, Vec::new());
    let both = [(node.acme.clone(), ENDED), (node.beta.clone(), BEGAN)];

    node.owner.until_asked_about_its_table().await;
    processor.until_it_runs(&both).await;
    node.hear_that_acme_ended();
    processor.until_it_runs(&both).await;
    assert_eq!(
        node.lost_branches(),
        None,
        "a list nobody confirmed ends no branch"
    );

    node.receive_the_present_list().await;
    node.until_acme_alone_ended(&processor).await;
    processor.stop().await;
}

/// The return of a node brings it the present list at once, so that list can be in place before the
/// unit starts there. Nobody sends another one then. The unit goes by it once the owner confirmed
/// it.
#[nervix_primitives::test]
async fn a_promoted_window_unit_goes_by_the_list_its_partitions_owner_confirms() {
    let mut node = ReturnedNode::new(OpenWindowFixture::promoted()).await;
    node.receive_the_present_list().await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = node
        .fixture
        .start(&node.runtime, &node.domain, &input, Vec::new());

    node.owner.until_asked_about_its_table().await;
    processor
        .until_it_runs(&[(node.acme.clone(), ENDED), (node.beta.clone(), BEGAN)])
        .await;
    assert_eq!(node.lost_branches(), None);

    node.owner.confirm_table();
    node.until_acme_alone_ended(&processor).await;
    processor.stop().await;
}

/// The partition's list can reach a node after the windows are back. Until it does, no branch ends
/// and nothing is reported. Then beta, which the list lacks, is reported as lost. Acme, which the
/// partition removes later by a decision of its own, is not.
#[nervix_primitives::test]
async fn a_promoted_window_unit_reports_lost_branches_once_its_partitions_list_arrives() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let acme_key = acme.clone().expect("acme is a concrete key");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: acme.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    schedule_parametrizer(&runtime, &domain);
    let owner = SilentOwner::beside(&runtime).await;
    let partition = runtime.install_test_branch_partition_without_table(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
    );
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    processor
        .until_it_runs(&[(acme.clone(), 3), (beta.clone(), 4)])
        .await;
    assert_eq!(
        window_counter(&runtime, "nervix_window_lost_branches_total"),
        None,
        "a list the node does not know yet ends no branch"
    );

    partition.replace(3, [(acme_key.clone(), 3)]);
    owner.confirm_table();
    processor.until_it_runs(&[(acme.clone(), 3)]).await;
    assert_eq!(
        window_counter(&runtime, "nervix_window_lost_branches_total"),
        Some(1),
        "the branch the arrived list lacks is reported as lost"
    );

    partition.publish(4, [(acme_key, 3, BranchDecisionKind::Remove)]);
    processor.until_it_runs(&[]).await;
    assert_eq!(
        window_counter(&runtime, "nervix_window_lost_branches_total"),
        Some(1),
        "a branch the partition removes by its own decision is not lost"
    );
    processor.stop().await;
}

/// A planned move can bring a window to a node that was out of reach shortly before. The unit looks
/// at its list with every scan, and the outdated one ends nothing either.
#[nervix_primitives::test]
async fn a_window_that_moves_to_a_node_with_an_outdated_list_goes_on() {
    const SCAN: Duration = Duration::from_millis(5);
    let mut fixture = OpenWindowFixture::new();
    fixture.template.parametrizer = Some(named("by_tenant"));
    let mut node = ReturnedNode::new(fixture).await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    // The owner before ended `acme` with its partition, so it hands over `beta` alone.
    let processor = node.fixture.spawn(
        &node.runtime,
        &node.domain,
        &input,
        vec![ProcessorBranchHandoff {
            key: node.beta.clone(),
            restored_at: Timestamp::from_unix_nanos(1_000),
            incarnation: BEGAN,
            wasm_generation: None,
            claimed_in: None,
            claimed_copy: None,
            pending_materialized: VecDeque::new(),
        }],
        false,
        SCAN,
    );
    let beta_alone = [(node.beta.clone(), BEGAN)];

    node.owner.until_asked_about_its_table().await;
    // Nothing shows a scan that ends no branch, so this leaves the unit time for a good many.
    sleep(Duration::from_millis(200)).await;
    processor.until_it_runs(&beta_alone).await;

    node.receive_the_present_list().await;
    processor.until_it_runs(&beta_alone).await;
    assert_eq!(node.window_of_beta().await, Some(vec![100]));
    processor.stop().await;
}

/// A unit that brought no branch back has nothing to compare, so it asks no owner about a list.
#[nervix_primitives::test]
async fn a_unit_that_restored_no_branch_asks_about_no_list() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    processor.until_it_runs(&[]).await;
    processor.stop().await;
    assert!(
        !owner.was_asked_about_its_table(),
        "nobody waits for an answer"
    );
}
