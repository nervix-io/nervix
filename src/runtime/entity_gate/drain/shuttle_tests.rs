//! What drives an entity gate's drain, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the drain of a held gate releases every row its node counts,
//!   whenever the task that answers the node's flushes registers and takes the row in, and that it
//!   ends with a branch whose guest it waits for.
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

/// Where a branch task keeps the row it took in until a flush releases it.
#[derive(Debug, Clone, Copy)]
enum Keeping {
    /// Among the input it collects.
    Collected,
    /// In its WASM guest, where only the count of unflushed guests shows it.
    InItsGuest,
}

impl Keeping {
    fn processor(self) -> NodeRef {
        let kind = match self {
            Self::Collected => ModelKind::Junction,
            Self::InItsGuest => ModelKind::WasmProcessor,
        };
        NodeRef::new(
            kind,
            ModelName::parse("keeping").assured("the check names a valid processor"),
        )
    }

    fn depths(self) -> BranchQuiesceDepths {
        match self {
            Self::Collected => BranchQuiesceDepths {
                collected_inputs: 1,
                ..BranchQuiesceDepths::default()
            },
            Self::InItsGuest => BranchQuiesceDepths {
                unflushed_guest: true,
                ..BranchQuiesceDepths::default()
            },
        }
    }
}

/// A processor's branch task: it takes part in the domain's flushes from its first poll on, takes
/// its input before it answers a flush, and holds the row it took in until a flush releases it.
async fn keep_until_flushed(
    runtime: Runtime,
    domain: DomainName,
    counters: Arc<NodeQuiesceCounters>,
    keeping: Keeping,
    mut input: mpsc::Receiver<NodeQuiesceWorkGuard>,
) {
    let mut participant = runtime.force_flush_participant(&domain, counters.clone());
    let mut gauges = BranchQuiesceGauges::new(counters);
    let mut kept = false;
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            Some(row) = input.recv() => {
                gauges.publish(keeping.depths());
                kept = true;
                drop(row);
            }
            flush = participant.changed() => {
                let flush = flush.assured("the domain flushes until its drain ends");
                gauges.publish(BranchQuiesceDepths::default());
                assert!(flush.complete());
                if kept {
                    return;
                }
            }
        }
    }
}

/// Holds the one unit of `processor` for `purpose`, flushes the domain as an engaging hold does, and
/// begins the hold's drain.
fn held_unit(
    runtime: &Runtime,
    domain: &DomainName,
    processor: &NodeRef,
    purpose: EntityGatePurpose,
    deadline: Instant,
) -> HeldEntityDrain {
    let targets = EntityGateTargets::Units(vec![NodeUnitRef::new(processor.clone(), Unit::SINGLE)]);
    let coordination = CoordinationIdentity::new(
        ClusterNodeName::parse("coordinator-a").assured("the check names a valid cluster node"),
        7,
        11,
    );
    let operation = Arc::new(EntityGateOperation::new(
        EntityGateScope::new(domain, &[], &targets, purpose),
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
    runtime.force_flush_domain(domain);
    runtime
        .entity_drain(&EntityDrainRequest {
            coordination,
            operation: held_for,
            domain: domain.clone(),
            step: EntityDrainStep::Settle,
        })
        .assured("the request names the held gate")
}

/// An emitter that never answers the flush of the engaging hold, as one whose destination is down.
fn an_emitter_that_answers_no_flush(
    runtime: &Runtime,
    domain: &DomainName,
) -> DomainForceFlushParticipant {
    let emitter = NodeRef::new(
        ModelKind::Emitter,
        ModelName::parse("unreached").assured("the check names a valid emitter"),
    );
    runtime.force_flush_participant(domain, runtime.node_quiesce_counters(domain, emitter))
}

/// The row is its node's work from the moment the node's supervisor takes it, so a drain waits for
/// it while the supervisor still hands it to the branch. Whatever flush the branch answers before
/// the row arrives, another one follows it. The drain of a move asks the unit of a guest on its own,
/// so an emitter that still owes the flush before keeps no guest from it.
fn a_drain_releases_a_row_its_branch_takes_in_late(
    purpose: EntityGatePurpose,
    keeping: Keeping,
    deadline: Instant,
) {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let processor = keeping.processor();
        let counters = runtime.node_quiesce_counters(&domain, processor.clone());
        let row = NodeQuiesceWorkGuard::begin(counters.clone());
        let unanswered = match keeping {
            Keeping::Collected => None,
            Keeping::InItsGuest => Some(an_emitter_that_answers_no_flush(&runtime, &domain)),
        };
        let held = held_unit(&runtime, &domain, &processor, purpose, deadline);

        let (hand_over, input) = mpsc::channel(1);
        let branch = nervix_primitives::task::spawn(keep_until_flushed(
            runtime.clone(),
            domain,
            counters,
            keeping,
            input,
        ));
        let supervisor = nervix_primitives::task::spawn(async move {
            hand_over
                .send(row)
                .await
                .assured("the branch takes its input until it has the row");
        });
        let status = runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the drain ends once the branch released the row");
        assert!(status.is_drained());
        supervisor.await.assured(CHECK_TASK_JOINS);
        branch.await.assured(CHECK_TASK_JOINS);
        drop(unanswered);
    });
}

/// A branch can end while its guest still has input, as when its partition removes it. The branch
/// here leaves the domain's flushes before its count of unflushed guests falls, so the end of the
/// flush it owed comes too early to tell the drain, and only that count does.
fn a_moves_drain_ends_with_the_branch_whose_guest_it_waits_for(deadline: Instant) {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let processor = Keeping::InItsGuest.processor();
        let counters = runtime.node_quiesce_counters(&domain, processor.clone());
        let row = NodeQuiesceWorkGuard::begin(counters.clone());
        let held = held_unit(
            &runtime,
            &domain,
            &processor,
            EntityGatePurpose::OwnershipHandoff,
            deadline,
        );
        let participant = runtime.force_flush_participant(&domain, counters.clone());
        let branch = nervix_primitives::task::spawn(async move {
            let mut gauges = BranchQuiesceGauges::new(counters);
            gauges.publish(Keeping::InItsGuest.depths());
            drop(row);
            nervix_primitives::task::yield_now().await;
            drop(participant);
            nervix_primitives::task::yield_now().await;
            drop(gauges);
        });
        let status = runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the drain ends once the branch ended");
        assert!(status.is_drained());
        branch.await.assured(CHECK_TASK_JOINS);
    });
}

fn explore(check: impl Fn(Instant) + Clone + Send + Sync + 'static) {
    // Any instant the checks never reach; Shuttle runs no clock.
    let deadline = Instant::now()
        .checked_add(Duration::from_secs(3600))
        .assured("an hour from now is a valid instant");
    let check = move || check(deadline);
    check_random(check.clone(), ITERATIONS);
    check_pct(check, ITERATIONS, PCT_DEPTH);
}

fn explore_a_late_row(purpose: EntityGatePurpose, keeping: Keeping) {
    explore(move |deadline| {
        a_drain_releases_a_row_its_branch_takes_in_late(purpose, keeping, deadline);
    });
}

#[test]
fn shuttle_an_alteration_drains_a_row_its_branch_takes_in_after_a_flush() {
    explore_a_late_row(EntityGatePurpose::ModelAlteration, Keeping::Collected);
}

#[test]
fn shuttle_a_planned_move_drains_a_row_its_branch_takes_in_after_a_flush() {
    explore_a_late_row(EntityGatePurpose::OwnershipHandoff, Keeping::Collected);
}

#[test]
fn shuttle_a_planned_move_drains_a_row_its_guest_keeps_after_a_flush() {
    explore_a_late_row(EntityGatePurpose::OwnershipHandoff, Keeping::InItsGuest);
}

#[test]
fn shuttle_a_planned_move_ends_its_drain_with_the_branch_whose_guest_it_waits_for() {
    explore(a_moves_drain_ends_with_the_branch_whose_guest_it_waits_for);
}
