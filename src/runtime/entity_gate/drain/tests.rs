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
}

impl FlushedBuffer {
    fn collection(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self::Collection(BranchQuiesceGauges::new(counters))
    }

    fn route(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self::Route(OutputBufferQuiesceGauge::new(counters))
    }

    fn take_in_a_row(&mut self) {
        match self {
            Self::Collection(gauges) => gauges.publish(BranchQuiesceDepths {
                collected_inputs: 1,
                ..BranchQuiesceDepths::default()
            }),
            Self::Route(gauge) => gauge.add_batch(),
        }
    }

    fn release_the_row(&mut self) {
        match self {
            Self::Collection(gauges) => gauges.publish(BranchQuiesceDepths::default()),
            Self::Route(gauge) => gauge.remove_batches(1),
        }
    }
}

/// A row counts as its graph node's work before the task that answers the node's flushes holds it.
/// A flush in between releases nothing, and the row leaves the node's count of work as it was once
/// it reaches the buffer, so the drain has to notice the arrival and flush again.
async fn a_late_row_is_flushed(
    purpose: EntityGatePurpose,
    buffer: fn(Arc<NodeQuiesceCounters>) -> FlushedBuffer,
) {
    let runtime = Runtime::default();
    let domain = domain("default");
    let junction = NodeRef::new(ModelKind::Junction, named::<ModelName>("collecting"));
    let targets = EntityGateTargets::Units(vec![NodeUnitRef::new(junction.clone(), Unit::SINGLE)]);
    let counters = runtime.node_quiesce_counters(&domain, junction);
    let mut participant = runtime.force_flush_participant(&domain, counters.clone());
    let mut buffer = buffer(counters.clone());
    let handed_over = NodeQuiesceWorkGuard::begin(counters);
    let identity = CoordinationIdentity::new(named("coordinator-a"), 7, 1);
    let coordination = nervix_models::GateOperation::Coordination(identity.clone());
    runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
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
    let held = runtime
        .entity_drain(&EntityDrainRequest {
            coordination: identity,
            operation: coordination,
            domain,
            step: EntityDrainStep::Settle,
        })
        .assured("the request names the hold engaged above");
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
        a_late_row_is_flushed(purpose, FlushedBuffer::collection).await;
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_row_a_route_buffers_after_the_flush_is_flushed_again() {
    for purpose in DRAINING_PURPOSES {
        nervix_primitives::task::consume_budget().await;
        a_late_row_is_flushed(purpose, FlushedBuffer::route).await;
    }
}
