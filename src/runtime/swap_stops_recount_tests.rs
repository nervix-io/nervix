//! A swap that changes the partition count of a parametrizer while a unit still restores its
//! branches.
//!
//! Layer: test harness.
//! - **Owns.** The test that such a swap gets through, with the input that waits for the restore,
//!   although the owner of the unit's partition will never say whether this node's list of its
//!   branches is current.
//! - **Depends on.** The production swap and unit loop, and a partition's owner on another node
//!   that refuses every question once a test has it do so.
//! - **Must not know.** What a node can say about the keys a unit claimed before, or how a unit
//!   takes a key over from another.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{
    DomainNodeRef, Model, NodeParametrization, ParametrizerPartitionEpoch, ScheduledDomain,
};
use nervix_primitives::time::{sleep, timeout};

use super::*;
use crate::{
    runtime::{
        parametrizer_partition::{
            TestBranchPartition,
            transition_tests::{changed_epoch, direct},
        },
        test_fixtures::{
            SilentOwner,
            node_worker_stack::on_a_node_worker_stack,
            running_domain::{relay_services, swap_running_domain},
            scheduled_domains::scheduled_repartitioning,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for what has to happen. Only a hang takes this long.
const PATIENCE: Duration = Duration::from_secs(120);

/// The unit whose restore has to wait. The change from four partitions to eight brings it keys that
/// partition 1 had until then.
const RESTORING: Unit = Unit::partition(5);

/// The lifetime of each branch, which a key keeps in whichever partition has it.
const LIFETIME: u64 = 4;

/// The key of the branch of tenant `name`, which belongs to the restoring unit.
fn restored_tenant(name: &str) -> BranchKey {
    let key = string_branch_key("tenant", name).assured("the name of a tenant makes a branch key");
    let seed = key.partition_seed();
    assert_eq!(direct(4).unit_of(seed), Unit::partition(1));
    assert_eq!(direct(8).unit_of(seed), RESTORING);
    key
}

/// The window `counts` with the relays it reads and writes, once for each tenant, while the count
/// of the partitions changes as `epoch` says. The window runs on `counts_on` and the relays run on
/// node-1. Each partition belongs to node-2.
fn schedule(
    domain: &DomainName,
    epoch: &ParametrizerPartitionEpoch,
    counts_on: &str,
) -> ScheduledDomain {
    let window = scheduled_statement(
        "CREATE WINDOW PROCESSOR counts FROM incoming ATTACHED WIDTH 100 MESSAGES STEP 100 \
         MESSAGES MAX STATE SIZE 1MiB UNPARAMETRIZED TO totals SET seq = COUNT(input.seq)",
    );
    let mut window = *window.node.config;
    let Model::WindowProcessor(declared) = &mut window else {
        panic!("the statement creates a window processor");
    };
    declared.parametrized_by = NodeParametrization::parametrized_by(named("by_tenant"));
    let followers = [
        test_tenant_relay("incoming", None),
        test_tenant_relay("totals", None),
        window,
    ];
    let mut scheduled = scheduled_repartitioning(domain, epoch, "node-2", followers);
    let counts_on = named::<ClusterNodeName>(counts_on);
    scheduled
        .placement
        .of_mut(&window_processor())
        .assured("the fixture schedules every follower it is given")
        .place_every_unit(Some(counts_on.clone()), vec![counts_on]);
    scheduled
}

fn window_processor() -> NodeRef {
    NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("counts"))
}

/// The domain on node-1, beside the owner of its partitions.
struct RestoringNode {
    runtime: Runtime,
    domain: DomainName,
}

impl RestoringNode {
    /// What this node follows of the restoring unit's partition.
    fn partition(&self) -> TestBranchPartition {
        let parametrizer = DomainNodeRef::node_in(
            self.domain.clone(),
            ModelKind::Parametrizer,
            named::<ModelName>("by_tenant"),
        );
        let service = self
            .runtime
            .inner
            .parametrizer_partitions
            .get(&DomainNodeUnitRef::new(parametrizer, RESTORING))
            .assured("the fixture's schedule installs every partition of its parametrizer")
            .value()
            .clone();
        TestBranchPartition { service }
    }

    /// Leaves this node the list the restoring unit kept of its branches, with only `branch` in it.
    fn keep_list_of_the_unit(&self, branch: BranchKey) {
        let placement = self
            .runtime
            .owner_state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::WindowProcessor,
                named::<ModelName>("counts"),
                RESTORING,
                None,
            )
            .assured("the fixture's schedule places the list of every unit");
        let last_ingestion = self
            .runtime
            .bind_domain_clock(&self.domain)
            .assured("the running domain has its clock")
            .snapshot()
            .assured("the clock of a running domain can be read")
            .now();
        let entry = BranchSnapshotEntry {
            key: Some(branch),
            last_ingestion,
            incarnation: LIFETIME,
            wasm: nervix_models::BranchWasmStates::none(),
        };
        let list = PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm: LIFETIME,
            payload: encode_branch_lru_snapshot(&[entry]).assured("a list of one branch encodes"),
        };
        self.runtime
            .persist_branch_lru_snapshot(placement, list)
            .assured("no later list of the unit is here");
    }

    /// Hands a row of `branch` to the relay that the window reads, and waits until the row waits at
    /// the restoring unit. Answers with what the row's source waits for.
    async fn send(&self, branch: BranchKey) -> AckCompletion {
        let incoming = relay_services(&self.runtime, &self.domain, "incoming");
        let schema = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .relay_schemas
            .get(&named::<RelayName>("incoming"))
            .assured("the fixture declares the relay")
            .clone();
        let (sender, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(
            schema,
            Some(branch),
            test_runtime_row([("seq".to_string(), RuntimeValue::I64(1))]),
            sender.clone(),
        )
        .assured("the row matches the schema of the relay");
        let taken = incoming.enqueue_owner_batch(&batch, RESTORING).await;
        assert!(
            taken.is_ok(),
            "the owner of a running relay takes every row"
        );
        sender.ack_success();
        drop(batch);
        let unit = NodeUnitRef::new(window_processor(), RESTORING);
        let counters = self.runtime.unit_quiesce_counters(&self.domain, unit);
        let arrived = timeout(PATIENCE, async {
            while counters.queued() == 0 {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(arrived.is_ok(), "the relay hands the row to its reader");
        completion
    }
}

/// A unit came back with a list of its branches that may be outdated, so it asks the owner of its
/// partition. A row waits at the unit until the owner has answered. Meanwhile the cluster finishes
/// the change of the count, and begins the next one without this node. From then on the owner knows
/// the former partition no longer and refuses each question about it.
///
/// The next change replaces the unit here, so the unit first takes the row. It would wait for the
/// owner's word for good, and the change, which only then installs the next partitions, would wait
/// for the unit.
#[test]
fn a_change_of_the_count_waits_for_no_owner_it_replaces() {
    on_a_node_worker_stack(async {
        let node = named::<ClusterNodeName>("node-1");
        let domain = domain("default");
        let runtime = Runtime::default();
        let mut owner = SilentOwner::beside(&runtime).await;
        let current = changed_epoch(direct(4), direct(8));
        let elsewhere = schedule(&domain, &current, "node-2");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        runtime
            .rebuild_domain_from_schedule(&node, &domain, Some(elsewhere.clone()), true)
            .await
            .assured("the fixture builds a running domain");
        let restoring = RestoringNode { runtime, domain };
        let RestoringNode { runtime, domain } = &restoring;

        // The unit's own list names a branch that this node's list of the partition lacks.
        let known = restored_tenant("zeta");
        restoring
            .partition()
            .replace(1, [(known.clone(), LIFETIME)]);
        restoring.keep_list_of_the_unit(restored_tenant("beta"));
        let here = schedule(domain, &current, "node-1");
        swap_running_domain(runtime, domain, &elsewhere, &here)
            .await
            .expect("nothing keeps the window from starting here");
        owner.until_asked_about_its_table().await;
        owner.take_activity();
        let row = restoring.send(known).await;

        owner.lose_graphs();
        let next =
            ParametrizerPartitionEpoch::changed(Some(&current.retired()), direct(8), direct(16));
        let recounted = schedule(domain, &next, "node-1");
        let began = Instant::now();
        let swap = swap_running_domain(runtime, domain, &here, &recounted);
        timeout(PATIENCE, swap)
            .await
            .expect("the swap waits for no word of an owner it replaces")
            .expect("nothing fails the swap");
        assert!(
            began.elapsed() < runtime.entity_gate_deadline(),
            "the unit has emptied before the swap gives up waiting for that"
        );
        let outcome = timeout(PATIENCE, row.wait())
            .await
            .expect("nothing holds a share of the row any more");
        assert_eq!(outcome, AckOutcome::Ack);
    });
}
