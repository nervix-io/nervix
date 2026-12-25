//! What drives an entity gate's drain, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that the drain of a held gate releases every row its node counts,
//!   whenever the task that answers the node's flushes registers and takes the row in.
//! - **Depends on.** The drain, the node's counters and gauges, the domain's force-flush
//!   coordinator, and the model harness's Shuttle runner.
//! - **Must not know.** What the row carries, or which graph node holds it.

use std::time::Duration;

use nervix_interconnect::{EntityDrainStep, EntityGatePurpose};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, DomainName, GateOperation, ModelKind, ModelName, NodeRef,
};
use nervix_primitives::{
    sync::{Arc, mpsc},
    time::Instant,
};

use super::*;

const ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// A processor's branch task: it takes part in the domain's flushes from its first poll on, takes
/// its input before it answers a flush, and holds the row it collected until a flush releases it.
async fn collect_until_flushed(
    runtime: Runtime,
    domain: DomainName,
    counters: Arc<NodeQuiesceCounters>,
    mut input: mpsc::Receiver<NodeQuiesceWorkGuard>,
) {
    let mut participant = runtime.force_flush_participant(&domain, counters.clone());
    let mut gauges = BranchQuiesceGauges::new(counters);
    let mut collected = false;
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            Some(row) = input.recv() => {
                gauges.publish(BranchQuiesceDepths {
                    collected_inputs: 1,
                    ..BranchQuiesceDepths::default()
                });
                collected = true;
                drop(row);
            }
            flush = participant.changed() => {
                let flush = flush.assured("the domain flushes until its drain ends");
                gauges.publish(BranchQuiesceDepths::default());
                assert!(flush.complete());
                if collected {
                    return;
                }
            }
        }
    }
}

/// The row is its node's work from the moment the node's supervisor takes it, so a drain waits for
/// it while the supervisor still hands it to the branch. Whatever flush the branch answers before
/// the row arrives, another one follows it.
fn a_drain_releases_a_row_its_branch_takes_in_late(purpose: EntityGatePurpose, deadline: Instant) {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let junction = NodeRef::new(
            ModelKind::Junction,
            ModelName::parse("collecting").assured("the check names a valid junction"),
        );
        let targets =
            EntityGateTargets::Units(vec![NodeUnitRef::new(junction.clone(), Unit::SINGLE)]);
        let counters = runtime.node_quiesce_counters(&domain, junction);
        let row = NodeQuiesceWorkGuard::begin(counters.clone());
        let coordination = CoordinationIdentity::new(
            ClusterNodeName::parse("coordinator-a").assured("the check names a valid cluster node"),
            7,
            11,
        );
        let operation = Arc::new(EntityGateOperation::new(
            EntityGateScope::new(&domain, &[], &targets, purpose),
            deadline,
        ));
        let held_for = GateOperation::Coordination(coordination.clone());
        operation.complete(EntityAlterHold {
            held_for: held_for.clone(),
            gates: EntityGateHold {
                gates: Vec::new(),
                branch_gates: Vec::new(),
            },
            targets,
            purpose,
            quiesced_ingestors: Vec::new(),
        });
        runtime
            .inner
            .entity_gate_holds
            .insert(held_for.clone(), operation);
        runtime.force_flush_domain(&domain);
        let held = runtime
            .entity_drain(&EntityDrainRequest {
                coordination,
                operation: held_for,
                domain: domain.clone(),
                step: EntityDrainStep::Settle,
            })
            .assured("the request names the held gate");

        let (hand_over, input) = mpsc::channel(1);
        let branch = nervix_primitives::task::spawn(collect_until_flushed(
            runtime.clone(),
            domain,
            counters,
            input,
        ));
        let supervisor = nervix_primitives::task::spawn(async move {
            hand_over
                .send(row)
                .await
                .assured("the branch takes its input until it collected the row");
        });
        let status = runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the drain ends once the branch released the row");
        assert!(status.is_drained());
        supervisor.await.assured(CHECK_TASK_JOINS);
        branch.await.assured(CHECK_TASK_JOINS);
    });
}

fn explore(purpose: EntityGatePurpose) {
    // Any instant the checks never reach; Shuttle runs no clock.
    let deadline = Instant::now()
        .checked_add(Duration::from_secs(3600))
        .assured("an hour from now is a valid instant");
    let check = move || a_drain_releases_a_row_its_branch_takes_in_late(purpose, deadline);
    check_random(check, ITERATIONS);
    check_pct(check, ITERATIONS, PCT_DEPTH);
}

#[test]
fn shuttle_an_alteration_drains_a_row_its_branch_takes_in_after_a_flush() {
    explore(EntityGatePurpose::ModelAlteration);
}

#[test]
fn shuttle_a_planned_move_drains_a_row_its_branch_takes_in_after_a_flush() {
    explore(EntityGatePurpose::OwnershipHandoff);
}
