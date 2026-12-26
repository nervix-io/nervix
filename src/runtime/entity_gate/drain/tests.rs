//! Native regression tests for what drives an entity gate's drain.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** When the drain of a held gate asks its domain for another force flush.
//! - **Depends on.** The drain, its node's work counters and the domain's force-flush coordinator.
//! - **Must not know.** What a graph node does with its rows, or how nodes exchange drains.

use std::{pin::pin, time::Duration};

use futures_util::poll;
use nervix_interconnect::{EntityDrainStep, EntityGatePurpose};
use nervix_models::{CoordinationIdentity, ModelKind, ModelName, NodeRef};
use nervix_primitives::{sync::Arc, time::Instant};

use super::*;

/// The changes that drain the graph nodes they hold with force flushes.
const DRAINING_PURPOSES: [EntityGatePurpose; 3] = [
    EntityGatePurpose::ModelAlteration,
    EntityGatePurpose::PartitionChange,
    EntityGatePurpose::OwnershipHandoff,
];

/// The most flushes a hold asks for while nothing moves: one as it engages, and one from its drain.
const FLUSHES_WITHOUT_AN_ARRIVAL: usize = 2;

/// A buffer a force flush releases, as the task that holds it reports its depth.
enum FlushedBuffer {
    /// The input a processor's branch collects.
    Collection(BranchQuiesceGauges),
    /// The output a route gathers into one batch.
    Route(OutputBufferQuiesceGauge),
    /// A WASM guest, which can keep the input it took in where no other count shows it.
    Guest(BranchQuiesceGauges),
}

impl FlushedBuffer {
    fn collection(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self::Collection(BranchQuiesceGauges::new(counters))
    }

    fn route(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self::Route(OutputBufferQuiesceGauge::new(counters))
    }

    fn guest(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self::Guest(BranchQuiesceGauges::new(counters))
    }

    fn take_in_a_row(&mut self) {
        match self {
            Self::Collection(gauges) => gauges.publish(BranchQuiesceDepths {
                collected_inputs: 1,
                ..BranchQuiesceDepths::default()
            }),
            Self::Route(gauge) => gauge.add_batch(),
            Self::Guest(gauges) => gauges.publish(BranchQuiesceDepths {
                unflushed_guest: true,
                ..BranchQuiesceDepths::default()
            }),
        }
    }

    fn release_the_row(&mut self) {
        match self {
            Self::Collection(gauges) | Self::Guest(gauges) => {
                gauges.publish(BranchQuiesceDepths::default());
            }
            Self::Route(gauge) => gauge.remove_batches(1),
        }
    }
}

/// Engages a hold for `purpose` over the one unit of `node`, whose relays it leaves open.
async fn held_unit(
    runtime: &Runtime,
    domain: &DomainName,
    node: &NodeRef,
    purpose: EntityGatePurpose,
) -> HeldEntityDrain {
    let targets = EntityGateTargets::Units(vec![NodeUnitRef::new(node.clone(), Unit::SINGLE)]);
    let identity = CoordinationIdentity::new(named("coordinator-a"), 7, 1);
    let coordination = nervix_models::GateOperation::Coordination(identity.clone());
    runtime
        .engage_entity_gate_operation(
            &coordination,
            domain,
            &[],
            &targets,
            purpose,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(30),
                reason: "a row that arrives late",
            },
        )
        .await
        .assured("a hold without relays engages at once");
    runtime
        .entity_drain(&EntityDrainRequest {
            coordination: identity,
            operation: coordination,
            domain: domain.clone(),
            step: EntityDrainStep::Settle,
        })
        .assured("the request names the hold engaged above")
}

/// A row counts as its graph node's work before the task that answers the node's flushes holds it.
/// A flush in between releases nothing, and the row leaves the node's count of work as it was once
/// it reaches the buffer, so the drain has to notice the arrival and flush again.
async fn a_late_row_is_flushed(
    kind: ModelKind,
    purpose: EntityGatePurpose,
    buffer: fn(Arc<NodeQuiesceCounters>) -> FlushedBuffer,
) {
    let runtime = Runtime::default();
    let domain = domain("default");
    let node = NodeRef::new(kind, named::<ModelName>("collecting"));
    let counters = runtime.node_quiesce_counters(&domain, node.clone());
    let mut participant = runtime.force_flush_participant(&domain, counters.clone());
    let mut buffer = buffer(counters.clone());
    let handed_over = NodeQuiesceWorkGuard::begin(counters);
    let held = held_unit(&runtime, &domain, &node, purpose).await;
    let mut drain = pin!(runtime.drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {}));

    let mut flushes = 0;
    loop {
        nervix_primitives::task::consume_budget().await;
        assert!(
            poll!(drain.as_mut()).is_pending(),
            "{purpose:?}: the node still holds the row"
        );
        let asked = participant
            .pending_completion()
            .assured("the domain's force flushes stay open");
        let Some(flush) = asked else {
            break;
        };
        // The row has not reached the buffer, so this flush releases nothing.
        assert!(flush.complete());
        flushes += 1;
        assert!(
            flushes <= FLUSHES_WITHOUT_AN_ARRIVAL,
            "{purpose:?}: a flush that released nothing is not repeated until something moves"
        );
    }
    assert!(flushes > 0, "{purpose:?}: the drain flushes what it finds");

    buffer.take_in_a_row();
    drop(handed_over);
    assert!(
        poll!(drain.as_mut()).is_pending(),
        "{purpose:?}: the buffer holds the row"
    );
    let asked = participant
        .pending_completion()
        .assured("the domain's force flushes stay open");
    let Some(flush) = asked else {
        panic!("{purpose:?}: no flush followed the row that reached its buffer after the last one");
    };
    buffer.release_the_row();
    assert!(flush.complete());
    let status = drain
        .await
        .assured("the hold outlives the drain of its last row");
    assert!(status.is_drained(), "{purpose:?}: nothing is left to drain");
}

#[nervix_primitives::test(start_paused = true)]
async fn a_row_a_branch_collects_after_the_flush_is_flushed_again() {
    for purpose in DRAINING_PURPOSES {
        nervix_primitives::task::consume_budget().await;
        a_late_row_is_flushed(ModelKind::Junction, purpose, FlushedBuffer::collection).await;
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_row_a_route_buffers_after_the_flush_is_flushed_again() {
    for purpose in DRAINING_PURPOSES {
        nervix_primitives::task::consume_budget().await;
        a_late_row_is_flushed(ModelKind::Junction, purpose, FlushedBuffer::route).await;
    }
}

/// The copy of a guest's state never holds a row, so a planned move asks the guest again.
#[nervix_primitives::test(start_paused = true)]
async fn a_row_a_guest_keeps_after_the_flush_is_flushed_again_before_its_unit_moves() {
    a_late_row_is_flushed(
        ModelKind::WasmProcessor,
        EntityGatePurpose::OwnershipHandoff,
        FlushedBuffer::guest,
    )
    .await;
}

/// The next flush of a domain begins only once everyone answered the last one, and an emitter whose
/// destination is down keeps that open. A move of a guest waits for no such emitter.
#[nervix_primitives::test(start_paused = true)]
async fn a_moving_guest_is_asked_again_while_an_emitter_still_owes_the_last_flush() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let guest = NodeRef::new(ModelKind::WasmProcessor, named::<ModelName>("keeping"));
    let emitter = NodeRef::new(ModelKind::Emitter, named::<ModelName>("unreached"));
    let _unanswered =
        runtime.force_flush_participant(&domain, runtime.node_quiesce_counters(&domain, emitter));
    let counters = runtime.node_quiesce_counters(&domain, guest.clone());
    let mut participant = runtime.force_flush_participant(&domain, counters.clone());
    let mut kept = FlushedBuffer::guest(counters.clone());
    let handed_over = NodeQuiesceWorkGuard::begin(counters);
    let held = held_unit(
        &runtime,
        &domain,
        &guest,
        EntityGatePurpose::OwnershipHandoff,
    )
    .await;
    let engaging = participant
        .pending_completion()
        .assured("the domain's force flushes stay open")
        .assured("a hold flushes its domain as it engages");
    assert!(engaging.complete());
    let mut drain = pin!(runtime.drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {}));
    assert!(
        poll!(drain.as_mut()).is_pending(),
        "the unit still holds the row"
    );

    kept.take_in_a_row();
    drop(handed_over);
    assert!(
        poll!(drain.as_mut()).is_pending(),
        "the guest keeps the row"
    );
    let asked = participant
        .pending_completion()
        .assured("the domain's force flushes stay open");
    let Some(flush) = asked else {
        panic!("the guest was not asked again, because the emitter owes the flush before");
    };
    kept.release_the_row();
    assert!(flush.complete());
    let status = drain
        .await
        .assured("the hold outlives the drain of its last row");
    assert!(status.is_drained(), "the guest released its row");
}

/// Nobody asks an alteration in place to wait for a guest: the guest's unit flushes it as it ends.
#[nervix_primitives::test(start_paused = true)]
async fn only_a_planned_move_waits_for_a_guest_that_took_input_in() {
    for purpose in [
        EntityGatePurpose::ModelAlteration,
        EntityGatePurpose::PartitionChange,
    ] {
        nervix_primitives::task::consume_budget().await;
        let runtime = Runtime::default();
        let domain = domain("default");
        let guest = NodeRef::new(ModelKind::WasmProcessor, named::<ModelName>("keeping"));
        let counters = runtime.node_quiesce_counters(&domain, guest.clone());
        let mut kept = FlushedBuffer::guest(counters);
        kept.take_in_a_row();
        let held = held_unit(&runtime, &domain, &guest, purpose).await;
        let status = runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the hold outlives its drain");
        assert!(status.is_drained(), "{purpose:?}: only the guest has a row");
    }
}
