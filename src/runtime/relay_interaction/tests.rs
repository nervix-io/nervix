//! Relay interaction evidence.
//!
//! Layer: harness.
//! - **Owns.** The regression tests of how a graph node's relay interaction receives, collects,
//!   counts and releases its input, and ends on a flush, a command or a stop.
//! - **Depends on.** The production relay interaction, relay fan-in and quiesce counters, and the
//!   shared runtime fixtures.
//! - **Must not know.** Which graph node runs the interaction, or what its batches carry.

use std::num::NonZeroUsize;

use arch_into::ArchInto as _;
use meticulous::ResultExt as _;
use nervix_models::{
    AckMode, CreateSchema, FieldName, ModelName, ParseAsType, RelayName, SchemaName, Timestamp,
};
use nervix_primitives::unmodeled::sync::OnceLock;

use super::*;
use crate::{
    runtime::{
        BranchKey, DomainClockAccessError, DomainClockLifecycle, NodeQuiesceCounters,
        RelayBroadcast, RelayRecordBatch, RelayRuntimeFanIn, RuntimeInputCollectPolicy,
        branch_work::WorkOrigin, domain, force_flush::DomainForceFlush, test_domain_clock,
        test_domain_clock_authority, test_fixtures::counted_branch, unpaced_domain_state,
    },
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{CompiledSchema, RuntimeValue, compile_schema, test_runtime_row},
};

fn schema() -> nervix_primitives::sync::Arc<CompiledSchema> {
    static SCHEMA: OnceLock<nervix_primitives::sync::Arc<CompiledSchema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            nervix_primitives::sync::Arc::new(compile_schema(&CreateSchema {
                labels: Default::default(),
                name: SchemaName::from(
                    &ModelName::parse("relay_interaction_test").expect("valid schema"),
                ),
                fields: vec![nervix_models::SchemaField {
                    name: FieldName::parse("value").expect("valid field"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            }))
        })
        .clone()
}

fn batch(value: i64) -> RelayRecordBatch {
    batch_with(value, None, AckSet::empty())
}

fn batch_with(value: i64, key: Option<BranchKey>, acks: AckSet) -> RelayRecordBatch {
    RelayRecordBatch::single(
        schema(),
        key,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(value)),
        acks,
    )
    .expect("test batch must build")
}

fn alternate_batch(acks: AckSet) -> RelayRecordBatch {
    let alternate_schema = nervix_primitives::sync::Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: SchemaName::from(
            &ModelName::parse("relay_interaction_alternate").expect("valid alternate schema"),
        ),
        fields: vec![nervix_models::SchemaField {
            name: FieldName::parse("value").expect("valid field"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    }));
    RelayRecordBatch::single(
        alternate_schema,
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::String("two".to_string()))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(2)),
        acks,
    )
    .expect("alternate test batch must build")
}

fn branch(value: &str) -> Option<BranchKey> {
    Some(
        BranchKey::from_fields([(
            FieldName::parse("tenant").expect("valid branch field"),
            RuntimeValue::String(value.to_string()),
        )])
        .expect("branch key must build"),
    )
}

fn value(batch: &RelayRecordBatch) -> i64 {
    let record = batch.runtime_row(0).expect("one row");
    let Ok(Some(RuntimeValue::I64(value))) = record.value("value") else {
        panic!("test value must be I64")
    };
    value
}

fn source(
    name: &str,
    capacity: usize,
    policy: Option<RuntimeInputCollectPolicy>,
) -> (RelayInteractionInput, RelayBroadcast<RelayRecordBatch>) {
    let relay = RelayName::parse(name).expect("valid relay");
    let broadcast =
        RelayBroadcast::with_capacity(NonZeroUsize::new(capacity).expect("nonzero test capacity"));
    let receiver = RelayRuntimeFanIn::new(broadcast.new_receiver());
    let input = match policy {
        Some(policy) => RelayInteractionInput::collecting(
            relay,
            receiver,
            policy,
            test_domain_clock(&domain("relay_interaction")),
            nervix_execution::HeldMemory::new().line(nervix_models::HeldMemoryHolder::Buffers),
        ),
        None => RelayInteractionInput::immediate(relay, receiver),
    };
    (input, broadcast)
}

fn force_flush_participant(
    counters: Option<nervix_primitives::sync::Arc<NodeQuiesceCounters>>,
) -> (
    nervix_primitives::sync::Arc<DomainForceFlush>,
    DomainForceFlushParticipant,
) {
    let coordinator = DomainForceFlush::new();
    let participant = DomainForceFlush::subscribe(&coordinator, counters);
    (coordinator, participant)
}

fn complete_force_flush<C>(event: RelayInteractionEvent<C>) {
    let RelayInteractionEvent::ForceFlush(completion) = event else {
        panic!("expected force-flush event")
    };
    assert!(completion.complete());
}

async fn event<C: RelayInteractionCommand>(
    interaction: &mut RelayInteraction<C>,
    wake: RuntimeWake,
) -> RelayInteractionEvent<C> {
    let (event, _work) = interaction
        .next(wake)
        .await
        .expect("interaction must advance")
        .into_parts();
    event
}

fn wake_in(timeout: std::time::Duration) -> RuntimeWake {
    RuntimeWake::after(timeout).assured("a fixture timeout fits the monotonic clock range")
}

fn wake_now() -> RuntimeWake {
    wake_in(std::time::Duration::ZERO)
}

#[nervix_primitives::test]
async fn consumes_every_batch_that_is_already_ready() {
    let (input, broadcast) = source("events", 3, None);
    for value in 1..=3 {
        nervix_primitives::task::consume_budget().await;
        broadcast
            .broadcast(batch(value))
            .await
            .expect("batch must queue");
    }
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");

    for expected in 1..=3 {
        nervix_primitives::task::consume_budget().await;
        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("ready batch {expected} was not consumed")
        };
        assert_eq!(value(&batch), expected);
    }
}

#[nervix_primitives::test]
async fn multiple_sources_remain_independent_and_make_progress() {
    let (left, left_broadcast) = source("left", 2, None);
    let (right, right_broadcast) = source("right", 2, None);
    left_broadcast
        .broadcast(batch(1))
        .await
        .expect("left must queue");
    right_broadcast
        .broadcast(batch(2))
        .await
        .expect("right must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![left, right], shutdown_rx, None, None)
        .expect("interaction must build");

    let mut observed = Vec::new();
    for _ in 0..2 {
        nervix_primitives::task::consume_budget().await;
        let RelayInteractionEvent::Batch { relay, batch } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("both sources must produce")
        };
        observed.push((relay.as_str().to_string(), value(&batch)));
    }
    observed.sort();
    assert_eq!(
        observed,
        [("left".to_string(), 1), ("right".to_string(), 2)]
    );
}

#[nervix_primitives::test]
async fn wake_precedes_ready_input_and_the_next_call_consumes_it() {
    let (input, broadcast) = source("events", 2, None);
    broadcast
        .broadcast(batch(1))
        .await
        .expect("first batch must queue");
    broadcast
        .broadcast(batch(2))
        .await
        .expect("second batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");

    assert!(matches!(
        event(&mut interaction, wake_now()).await,
        RelayInteractionEvent::Wake
    ));
    for expected in [1, 2] {
        nervix_primitives::task::consume_budget().await;
        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("ready batch {expected} must follow the serviced wake")
        };
        assert_eq!(value(&batch), expected);
    }
}

#[nervix_primitives::test]
async fn round_robin_mux_services_eight_ready_sources() {
    let mut inputs = Vec::new();
    let mut broadcasts = Vec::new();
    for index in 0..8 {
        nervix_primitives::task::consume_budget().await;
        let (input, broadcast) = source(&format!("source_{index}"), 1, None);
        broadcast
            .broadcast(batch(index))
            .await
            .expect("source batch must queue");
        inputs.push(input);
        broadcasts.push(broadcast);
    }
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction =
        RelayInteraction::new(inputs, shutdown_rx, None, None).expect("interaction must build");

    let mut observed = Vec::new();
    for _ in 0..8 {
        nervix_primitives::task::consume_budget().await;
        let RelayInteractionEvent::Batch { relay, batch } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("every ready source must make progress")
        };
        observed.push((relay.as_str().to_string(), value(&batch)));
    }
    assert_eq!(
        observed,
        (0..8)
            .map(|index| (format!("source_{index}"), index))
            .collect::<Vec<_>>()
    );
    drop(broadcasts);
}

#[nervix_primitives::test]
async fn independent_sources_preserve_each_queue_without_a_global_order() {
    let (source_a, sender_a) = source("source_a", 2, None);
    let (source_b, sender_b) = source("source_b", 2, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![source_a, source_b], shutdown_rx, None, None)
        .assured("both source queues are distinct and the input list is non-empty");

    // The emitter has consumed A3 before the next source's requests are admitted.
    sender_a
        .broadcast(batch(3))
        .await
        .assured("the interaction retains A's receiver and its queue has room");
    let RelayInteractionEvent::Batch {
        relay,
        batch: first,
    } = event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("A3 is the only ready carrier");
    };
    assert_eq!(relay.as_str(), "source_a");
    assert_eq!(value(&first), 3);

    // Admission completes B5, B6, A4, A7 in that order while the emitter is not polled.
    // Each queue preserves its own order; receiving still services both ready sources.
    for next in [5, 6] {
        nervix_primitives::task::consume_budget().await;
        sender_b
            .broadcast(batch(next))
            .await
            .assured("the interaction retains B's receiver and both carriers fit its queue");
    }
    for next in [4, 7] {
        nervix_primitives::task::consume_budget().await;
        sender_a
            .broadcast(batch(next))
            .await
            .assured("the interaction retains A's receiver and both carriers fit its queue");
    }
    let mut received = Vec::new();
    for _ in 0..4 {
        nervix_primitives::task::consume_budget().await;
        let RelayInteractionEvent::Batch { relay, batch } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("all four admitted carriers must arrive");
        };
        received.push((relay.as_str().to_string(), value(&batch)));
    }
    assert_eq!(
        received,
        [
            ("source_b".to_string(), 5),
            ("source_a".to_string(), 4),
            ("source_b".to_string(), 6),
            ("source_a".to_string(), 7),
        ]
    );
}

#[nervix_primitives::test]
async fn ready_hot_source_cannot_starve_another_source() {
    let (hot, hot_broadcast) = source("hot", 3, None);
    let (other, other_broadcast) = source("other", 1, None);
    for value in 1..=3 {
        nervix_primitives::task::consume_budget().await;
        hot_broadcast
            .broadcast(batch(value))
            .await
            .expect("hot-source batch must queue");
    }
    other_broadcast
        .broadcast(batch(10))
        .await
        .expect("other-source batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![hot, other], shutdown_rx, None, None)
        .expect("interaction must build");

    let mut observed = Vec::new();
    for _ in 0..4 {
        nervix_primitives::task::consume_budget().await;
        let RelayInteractionEvent::Batch { relay, batch } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("all ready batches must make progress")
        };
        observed.push((relay.as_str().to_string(), value(&batch)));
    }
    assert_eq!(
        observed,
        [
            ("hot".to_string(), 1),
            ("other".to_string(), 10),
            ("hot".to_string(), 2),
            ("hot".to_string(), 3),
        ]
    );
}

#[nervix_primitives::test]
async fn output_wake_wins_without_discarding_a_due_collection() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_millis(1),
        max_batch_size: None,
    };
    let (input, _broadcast) = source("events", 1, Some(policy));
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");

    {
        let receive = interaction.next(RuntimeWake::never());
        tokio::pin!(receive);
        assert!(futures_util::poll!(&mut receive).is_pending());
    }
    // Observe the empty input before arming a collection. Stage the accepted batch through
    // its production owner, then establish that its domain-owned deadline is ready.
    let accepted = interaction
        .inputs
        .accept(0, batch(1))
        .assured("the fixture owns a live unpaced clock and a valid batch");
    assert!(accepted.is_none(), "the batch must remain collected");
    let deadlines = interaction.inputs.collection_deadlines();
    let [(clock, deadline)] = deadlines.as_slice() else {
        panic!("one collected unparametrized batch must have one collection deadline");
    };
    wait_for_branch_buffer_deadline(clock, deadline.clone())
        .await
        .assured("the fixture keeps its domain clock installed throughout the wait");

    assert!(matches!(
        event(&mut interaction, wake_now()).await,
        RelayInteractionEvent::Wake
    ));
    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("due collection must remain available after the wake")
    };
    assert_eq!(value(&batch), 1);
}

#[nervix_primitives::test]
async fn paused_input_preserves_ready_relay_backpressure_until_resumed() {
    let (input, sender) = source("orders", 2, None);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");
    sender
        .broadcast(batch(1))
        .await
        .expect("batch must become ready");

    let (wake, _work) = interaction
        .next_with_input(wake_now(), false)
        .await
        .expect("wake must remain observable while input is paused")
        .into_parts();
    assert!(matches!(wake, RelayInteractionEvent::Wake));
    assert_eq!(interaction.inputs.sources[0].receiver.pending_len(), 1);

    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("resuming input must deliver the ready batch")
    };
    assert_eq!(value(&batch), 1);
}

#[nervix_primitives::test]
async fn force_flush_respects_a_normal_input_pause() {
    let (input, sender) = source("orders", 2, None);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (coordinator, participant) = force_flush_participant(None);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, Some(participant), None)
        .expect("interaction must build");
    sender
        .broadcast(batch(1))
        .await
        .expect("batch must become ready");
    coordinator.request();

    let (work, _guard) = interaction
        .next_with_input(RuntimeWake::never(), false)
        .await
        .expect("force flush must remain observable")
        .into_parts();
    complete_force_flush(work);
    assert_eq!(interaction.inputs.sources[0].receiver.pending_len(), 1);

    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("resuming input must deliver the batch retained across force flush")
    };
    assert_eq!(value(&batch), 1);
}

#[nervix_primitives::test]
async fn collection_deadline_releases_every_row_for_its_branch() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_millis(50),
        max_batch_size: None,
    };
    let (input, broadcast) = source("events", 2, Some(policy));
    broadcast
        .broadcast(batch(1))
        .await
        .expect("first batch must queue");
    broadcast
        .broadcast(batch(2))
        .await
        .expect("second batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, None, Some(counters.clone()))
            .expect("interaction must build");

    let mut ready = interaction.inputs.pending_snapshot();
    for expected in [1, 2] {
        let ReadyInput::Batch(source, batch, work) =
            interaction.inputs.try_recv_snapshot(&mut ready)
        else {
            panic!("queued batch {expected} must be ready")
        };
        assert!(
            interaction
                .inputs
                .accept(source, batch)
                .expect("queued batch must enter its collection")
                .is_none(),
            "neither queued batch reaches a size boundary"
        );
        drop(work);
    }
    assert!(matches!(
        interaction.inputs.try_recv_snapshot(&mut ready),
        ReadyInput::Exhausted
    ));
    assert_eq!(counters.outstanding_work(), 2);

    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("collection timer must release input")
    };
    assert_eq!(batch.message_count(), 2);
}

/// An emitter and a reingestor read a branch from outside it. The branch waits for the answer of an
/// attached one, however long that collects its input. A detached one never answers, so its input
/// is in motion in the branch only until it has it.
#[nervix_primitives::test]
async fn a_batch_leaves_its_branch_once_a_detached_reader_outside_it_has_it() {
    for (mode, counted) in [(AckMode::Attached, true), (AckMode::Detached, false)] {
        nervix_primitives::task::consume_budget().await;
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 1, Some(policy));
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction =
            RelayInteraction::new(vec![input.outside_branches(mode)], shutdown_rx, None, None)
                .expect("interaction must build");
        let acme = counted_branch("acme");
        let mut acks = AckSet::empty();
        acks.hold(
            acme.start(WorkOrigin::Accepted)
                .expect("a living branch takes input"),
        );
        broadcast
            .broadcast(batch_with(1, branch("acme"), acks))
            .await
            .expect("batch must queue");
        assert!(
            acme.read().accepted,
            "a batch that no reader has taken yet is in motion"
        );

        let mut ready = interaction.inputs.pending_snapshot();
        let ReadyInput::Batch(source, batch, _work) =
            interaction.inputs.try_recv_snapshot(&mut ready)
        else {
            panic!("the queued batch must be ready")
        };
        assert!(
            interaction
                .inputs
                .accept(source, batch)
                .expect("the batch must enter its collection")
                .is_none(),
            "the batch waits for the end of its collection"
        );
        assert_eq!(acme.read().accepted, counted, "in an {mode:?} reader");
    }
}

#[nervix_primitives::test]
async fn collection_size_boundary_releases_without_waiting_for_timer() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: Some(0),
    };
    let (input, broadcast) = source("events", 2, Some(policy));
    broadcast
        .broadcast(batch(1))
        .await
        .expect("first batch must queue");
    broadcast
        .broadcast(batch(2))
        .await
        .expect("second batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");

    for expected in [1, 2] {
        nervix_primitives::task::consume_budget().await;
        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("size boundary must release batch {expected}")
        };
        assert_eq!(value(&batch), expected);
    }
}

#[nervix_primitives::test]
async fn force_flush_latches_and_drains_every_source_before_firing() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    let (left, left_broadcast) = source("left", 2, Some(policy));
    let (right, right_broadcast) = source("right", 2, Some(policy));
    for value in [1, 2] {
        nervix_primitives::task::consume_budget().await;
        left_broadcast
            .broadcast(batch(value))
            .await
            .expect("left must queue");
    }
    right_broadcast
        .broadcast(batch(3))
        .await
        .expect("right must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    let mut interaction = RelayInteraction::new(
        vec![left, right],
        shutdown_rx,
        Some(force_participant),
        None,
    )
    .expect("interaction must build");
    force_flush.request();

    let mut rows = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        match event(&mut interaction, RuntimeWake::never()).await {
            RelayInteractionEvent::Batch { batch, .. } => {
                for row in 0..batch.message_count().arch_into() {
                    let record = batch.runtime_row(row).expect("row must exist");
                    let Ok(Some(RuntimeValue::I64(value))) = record.value("value") else {
                        panic!("row value must be I64")
                    };
                    rows.push(value);
                }
            }
            RelayInteractionEvent::ForceFlush(completion) => {
                assert!(completion.complete());
                break;
            }
            other => panic!("unexpected event while force flushing: {other:?}"),
        }
    }
    rows.sort_unstable();
    assert_eq!(rows, [1, 2, 3]);
}

#[nervix_primitives::test]
async fn force_flush_preserves_source_and_branch_collection_boundaries() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    let (input, broadcast) = source("events", 4, Some(policy));
    for (value, tenant) in [(1, "alpha"), (2, "beta"), (3, "alpha"), (4, "beta")] {
        nervix_primitives::task::consume_budget().await;
        broadcast
            .broadcast(batch_with(value, branch(tenant), AckSet::empty()))
            .await
            .expect("parametrized batch must queue");
    }
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
            .expect("interaction must build");
    force_flush.request();

    let mut groups = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        match event(&mut interaction, RuntimeWake::never()).await {
            RelayInteractionEvent::Batch { relay, batch } => {
                let Some(key) = batch.key.as_ref() else {
                    panic!("collected branch must be retained");
                };
                let Some(value) = key.field_value("tenant") else {
                    panic!("collected branch must retain its tenant");
                };
                let RuntimeValue::String(tenant) = value else {
                    panic!("collected tenant branch value must be STRING");
                };
                let tenant = tenant.clone();
                groups.push((relay.as_str().to_string(), tenant, batch.message_count()));
            }
            RelayInteractionEvent::ForceFlush(completion) => {
                assert!(completion.complete());
                break;
            }
            other => panic!("unexpected event while draining branches: {other:?}"),
        }
    }
    groups.sort();
    assert_eq!(
        groups,
        [
            ("events".to_string(), "alpha".to_string(), 2),
            ("events".to_string(), "beta".to_string(), 2),
        ]
    );
}

#[nervix_primitives::test]
async fn force_flush_uses_a_finite_ready_snapshot() {
    let (input, broadcast) = source("events", 2, None);
    broadcast
        .broadcast(batch(1))
        .await
        .expect("pre-cut batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
            .expect("interaction must build");
    force_flush.request();

    let RelayInteractionEvent::Batch {
        batch: pre_cut_batch,
        ..
    } = event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("pre-cut batch must drain")
    };
    assert_eq!(value(&pre_cut_batch), 1);
    broadcast
        .broadcast(batch(2))
        .await
        .expect("post-cut batch must queue");
    complete_force_flush(event(&mut interaction, RuntimeWake::never()).await);
    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("post-cut batch must remain for normal processing")
    };
    assert_eq!(value(&batch), 2);
}

#[nervix_primitives::test]
async fn force_flush_drain_remains_interruptible_by_later_shutdown() {
    let (input, broadcast) = source("events", 1, None);
    broadcast
        .broadcast(batch(1))
        .await
        .expect("pre-cut batch must queue");
    let (shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
            .expect("interaction must build");
    force_flush.request();

    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Batch { .. }
    ));
    assert!(interaction.is_draining());
    assert!(!interaction.is_terminal_drain());
    shutdown_tx.send(true).expect("shutdown must send");

    complete_force_flush(event(&mut interaction, RuntimeWake::never()).await);
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
    ));
}

#[nervix_primitives::test]
async fn shutdown_drains_queued_and_collected_batches_before_stopping() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    let (input, broadcast) = source("events", 3, Some(policy));
    for value in 1..=3 {
        nervix_primitives::task::consume_budget().await;
        broadcast
            .broadcast(batch(value))
            .await
            .expect("batch must queue");
    }
    let (shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");
    shutdown_tx.send(true).expect("shutdown must send");

    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("shutdown must drain accepted input")
    };
    assert_eq!(batch.message_count(), 3);
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
    ));
}

#[nervix_primitives::test]
async fn closed_shutdown_channel_drains_then_stops() {
    let (input, broadcast) = source("events", 1, None);
    broadcast
        .broadcast(batch(1))
        .await
        .expect("batch must queue");
    let (shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    drop(shutdown_tx);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");

    let first = nervix_primitives::time::timeout(
        std::time::Duration::from_millis(100),
        interaction.next(RuntimeWake::never()),
    )
    .await
    .expect("closed shutdown channel must not spin")
    .expect("queued batch must drain")
    .into_parts()
    .0;
    assert!(matches!(first, RelayInteractionEvent::Batch { .. }));
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
    ));
}

#[nervix_primitives::test]
async fn one_closed_source_does_not_stop_other_sources() {
    let (left, left_broadcast) = source("left", 1, None);
    let (right, right_broadcast) = source("right", 1, None);
    drop(left_broadcast);
    right_broadcast
        .broadcast(batch(9))
        .await
        .expect("open source must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![left, right], shutdown_rx, None, None)
        .expect("interaction must build");

    let RelayInteractionEvent::Batch { relay, batch } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("open source must continue after its sibling closes")
    };
    assert_eq!(relay.as_str(), "right");
    assert_eq!(value(&batch), 9);
    drop(right_broadcast);
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::InputsClosed)
    ));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TestCommand {
    Inspect,
    Stop,
}

impl RelayInteractionCommand for TestCommand {
    fn drain_inputs_before_handling(&self) -> bool {
        matches!(self, Self::Stop)
    }

    fn cancels_external_waits_while_draining(&self) -> bool {
        matches!(self, Self::Stop)
    }
}

#[derive(Debug)]
struct DefaultCommand;

impl RelayInteractionCommand for DefaultCommand {}

#[test]
fn commands_are_immediate_by_default() {
    assert!(!DefaultCommand.drain_inputs_before_handling());
    assert!(!DefaultCommand.cancels_external_waits_while_draining());
}

#[test]
fn finite_snapshot_handles_empty_and_closed_receivers() {
    let (input, broadcast) = source("events", 1, None);
    let mut inputs =
        RelayInteractionInputs::new(vec![input], None).expect("interaction inputs must build");

    let mut remaining = vec![1];
    assert!(matches!(
        inputs.try_recv_snapshot(&mut remaining),
        ReadyInput::Exhausted
    ));
    assert_eq!(remaining, vec![0]);
    assert!(!inputs.sources[0].closed);

    drop(broadcast);
    let mut remaining = vec![1];
    assert!(matches!(
        inputs.try_recv_snapshot(&mut remaining),
        ReadyInput::Exhausted
    ));
    assert_eq!(remaining, vec![0]);
    assert!(inputs.sources[0].closed);
}

#[nervix_primitives::test]
async fn first_terminal_drain_reason_is_latched() {
    let (input, _broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");

    interaction.begin_drain(DrainFinish::Stop(RelayInteractionStop::Shutdown), true);
    interaction.begin_drain(DrainFinish::Stop(RelayInteractionStop::InputsClosed), true);

    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
    ));
}

#[nervix_primitives::test]
async fn graceful_command_drains_but_regular_command_is_immediate() {
    let (input, broadcast) = source("events", 1, None);
    broadcast
        .broadcast(batch(1))
        .await
        .expect("batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (command_tx, command_rx) = nervix_primitives::sync::mpsc::channel(2);
    let mut interaction =
        RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
            .expect("interaction must build");
    command_tx
        .send(TestCommand::Inspect)
        .await
        .expect("inspect must send");

    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Command(TestCommand::Inspect)
    ));
    command_tx
        .send(TestCommand::Stop)
        .await
        .expect("stop must send");
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Batch { .. }
    ));
    assert!(interaction.is_draining());
    assert!(interaction.is_terminal_drain());
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Command(TestCommand::Stop)
    ));
    assert!(!interaction.is_draining());
    assert!(interaction.is_terminal_drain());
}

#[nervix_primitives::test]
async fn command_arriving_while_waiting_uses_the_same_drain_contract() {
    let (input, broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (command_tx, command_rx) = nervix_primitives::sync::mpsc::channel(2);
    let mut interaction =
        RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
            .expect("interaction must build");

    {
        let waiting = interaction.next(RuntimeWake::never());
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        command_tx
            .send(TestCommand::Inspect)
            .await
            .expect("inspect must send");
        let (event, _work) = waiting
            .await
            .expect("command must wake interaction")
            .into_parts();
        assert!(matches!(
            event,
            RelayInteractionEvent::Command(TestCommand::Inspect)
        ));
    }

    let (received, _work) = {
        let waiting = interaction.next(RuntimeWake::never());
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        broadcast
            .broadcast(batch(1))
            .await
            .expect("pre-command batch must queue");
        command_tx
            .send(TestCommand::Stop)
            .await
            .expect("stop must send");
        waiting
            .await
            .expect("stop must wake interaction")
            .into_parts()
    };
    assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Command(TestCommand::Stop)
    ));
}

#[nervix_primitives::test]
async fn a_deferred_command_keeps_its_cut_across_a_maintenance_wake() {
    let (input, broadcast) = source("events", 2, None);
    let (_shutdown, shutdown_rx) = watch::channel(false);
    let (commands, command_rx) = mpsc::channel(1);
    let mut interaction =
        RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
            .expect("interaction must build");
    broadcast
        .broadcast(batch(1))
        .await
        .expect("first batch queues");
    commands
        .send(TestCommand::Stop)
        .await
        .expect("the command queues");

    let (woke, _) = interaction
        .next_with_command_drain(wake_now(), false, |_| RelayCommandDrain::Deferred)
        .await
        .expect("maintenance can wake while the input waits")
        .into_parts();
    assert!(matches!(woke, RelayInteractionEvent::Wake));
    broadcast
        .broadcast(batch(2))
        .await
        .expect("second batch queues");

    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("the original cut can now deliver its batch");
    };
    assert_eq!(value(&batch), 1);
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Command(TestCommand::Stop)
    ));
    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("the later input stayed in its relay outside the command's cut");
    };
    assert_eq!(value(&batch), 2);
}

#[nervix_primitives::test]
async fn shutdown_interrupts_a_deferred_command_and_drains_input() {
    let (input, broadcast) = source("events", 1, None);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (commands, command_rx) = mpsc::channel(1);
    let mut interaction =
        RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
            .expect("interaction must build");
    broadcast
        .broadcast(batch(1))
        .await
        .expect("the batch queues");
    commands
        .send(TestCommand::Stop)
        .await
        .expect("the command queues");

    let (received, _) = {
        let waiting = interaction
            .next_with_command_drain(RuntimeWake::never(), false, |_| RelayCommandDrain::Deferred);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        shutdown
            .send(true)
            .expect("shutdown changes while the cut waits");
        waiting
            .await
            .expect("shutdown wakes the drain")
            .into_parts()
    };
    assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
    ));
}

#[nervix_primitives::test]
async fn shutdown_arriving_while_waiting_drains_ready_input() {
    let (input, broadcast) = source("events", 1, None);
    let (shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");
    let (received, _work) = {
        let waiting = interaction.next(RuntimeWake::never());
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        broadcast
            .broadcast(batch(1))
            .await
            .expect("pre-shutdown batch must queue");
        shutdown_tx.send(true).expect("shutdown must send");
        waiting
            .await
            .expect("shutdown must wake interaction")
            .into_parts()
    };
    assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
    ));
}

#[nervix_primitives::test]
async fn force_flush_arriving_while_waiting_drains_ready_input() {
    let (input, broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
            .expect("interaction must build");
    let (received, _work) = {
        let waiting = interaction.next(RuntimeWake::never());
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        broadcast
            .broadcast(batch(1))
            .await
            .expect("pre-flush batch must queue");
        force_flush.request();
        waiting
            .await
            .expect("force flush must wake interaction")
            .into_parts()
    };
    assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
    complete_force_flush(event(&mut interaction, RuntimeWake::never()).await);
}

#[nervix_primitives::test]
async fn future_wake_deadline_interrupts_an_idle_input_wait() {
    let (input, _broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");

    assert!(matches!(
        event(
            &mut interaction,
            wake_in(std::time::Duration::from_millis(1))
        )
        .await,
        RelayInteractionEvent::Wake
    ));
}

#[nervix_primitives::test]
async fn closed_command_channel_drains_then_stops() {
    let (input, broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (command_tx, command_rx) = nervix_primitives::sync::mpsc::channel::<TestCommand>(1);
    let mut interaction =
        RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
            .expect("interaction must build");

    let (received, _work) = {
        let waiting = interaction.next(RuntimeWake::never());
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        drop(command_tx);
        waiting
            .await
            .expect("command closure must wake interaction")
            .into_parts()
    };
    assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::CommandsClosed)
    ));
}

#[nervix_primitives::test]
async fn command_channel_closed_before_poll_stops_after_the_ready_cut() {
    let (input, broadcast) = source("events", 1, None);
    broadcast
        .broadcast(batch(1))
        .await
        .expect("batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (command_tx, command_rx) = nervix_primitives::sync::mpsc::channel::<TestCommand>(1);
    drop(command_tx);
    let mut interaction =
        RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
            .expect("interaction must build");

    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Batch { .. }
    ));
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::CommandsClosed)
    ));
}

#[nervix_primitives::test]
async fn closed_force_flush_channel_stops_after_draining() {
    let (input, broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
            .expect("interaction must build");

    let (received, _work) = {
        let waiting = interaction.next(RuntimeWake::never());
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        force_flush.close();
        waiting
            .await
            .expect("force channel closure must wake interaction")
            .into_parts()
    };
    assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::ForceFlushClosed)
    ));
}

#[nervix_primitives::test]
async fn force_flush_closed_before_poll_stops_after_the_ready_cut() {
    let (input, broadcast) = source("events", 1, None);
    broadcast
        .broadcast(batch(1))
        .await
        .expect("batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    force_flush.close();
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
            .expect("interaction must build");

    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Batch { .. }
    ));
    assert!(matches!(
        event(&mut interaction, RuntimeWake::never()).await,
        RelayInteractionEvent::Stopped(RelayInteractionStop::ForceFlushClosed)
    ));
}

#[nervix_primitives::test]
async fn quiesce_counts_collected_and_in_flight_work() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    let (input, broadcast) = source("events", 1, Some(policy));
    broadcast
        .broadcast(batch(1))
        .await
        .expect("batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
    let (force_flush, force_participant) = force_flush_participant(Some(counters.clone()));
    let mut interaction = RelayInteraction::new(
        vec![input],
        shutdown_rx,
        Some(force_participant),
        Some(counters.clone()),
    )
    .expect("interaction must build");

    {
        let pending = interaction.next(RuntimeWake::never());
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
    }
    assert_eq!(counters.outstanding_work(), 1);
    force_flush.request();
    let work = interaction
        .next(RuntimeWake::never())
        .await
        .expect("batch must release");
    assert_eq!(counters.outstanding_work(), 2);
    drop(work);
    assert_eq!(counters.outstanding_work(), 1);
    complete_force_flush(event(&mut interaction, RuntimeWake::never()).await);
    assert_eq!(counters.outstanding_work(), 0);
}

#[nervix_primitives::test]
async fn ready_dequeue_owns_work_before_receiver_becomes_empty() {
    let (input, broadcast) = source("events", 1, None);
    broadcast
        .broadcast(batch(1))
        .await
        .expect("batch must queue");
    let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
    let mut inputs = RelayInteractionInputs::new(vec![input], Some(counters.clone()))
        .expect("inputs must build");

    let received = std::future::poll_fn(|cx| inputs.poll_recv(cx))
        .await
        .expect("ready input must dequeue");
    assert_eq!(inputs.pending_snapshot(), [0]);
    assert_eq!(counters.outstanding_work(), 1);
    drop(received.work);
    assert_eq!(counters.outstanding_work(), 0);
}

#[nervix_primitives::test]
async fn dequeue_to_collection_has_overlapping_quiesce_accounting() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    let (input, broadcast) = source("events", 1, Some(policy));
    broadcast
        .broadcast(batch(1))
        .await
        .expect("batch must queue");
    let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
    let mut inputs = RelayInteractionInputs::new(vec![input], Some(counters.clone()))
        .expect("inputs must build");

    let received = std::future::poll_fn(|cx| inputs.poll_recv(cx))
        .await
        .expect("ready input must dequeue");
    assert!(
        inputs
            .accept(received.source, received.batch)
            .expect("collection must accept batch")
            .is_none()
    );
    assert_eq!(counters.outstanding_work(), 2);
    drop(received.work);
    assert_eq!(counters.outstanding_work(), 1);
}

/// A drain whose flush ran before a batch reached the node learns of the batch when the node
/// lets it go, into a collection or into anything else the node keeps until a flush. Looking for
/// a batch that is not there tells the drain nothing.
#[nervix_primitives::test]
async fn a_batch_taken_in_while_a_drain_observes_arrives_once_the_node_lets_it_go() {
    let collecting = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    for policy in [None, Some(collecting)] {
        let (input, broadcast) = source("events", 1, policy);
        let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
        let mut inputs = RelayInteractionInputs::new(vec![input], Some(counters.clone()))
            .expect("inputs must build");
        for observed in [false, true] {
            let drain = observed.then(|| counters.admitted_count().observe());
            assert!(
                futures_util::poll!(std::future::poll_fn(|cx| inputs.poll_recv(cx))).is_pending()
            );
            broadcast
                .broadcast(batch(1))
                .await
                .expect("batch must queue");
            let received = std::future::poll_fn(|cx| inputs.poll_recv(cx))
                .await
                .expect("ready input must dequeue");
            let handed_on = inputs
                .accept(received.source, received.batch)
                .expect("the input must accept the batch");
            assert_eq!(handed_on.is_some(), policy.is_none());
            assert_eq!(
                counters.buffered_admissions(),
                0,
                "the batch is still in the node's hands"
            );
            drop(received.work);
            assert_eq!(counters.buffered_admissions(), u64::from(observed));
            drop(drain);
        }
    }
}

#[nervix_primitives::test]
async fn dropping_interaction_releases_collected_quiesce_work() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    let (input, broadcast) = source("events", 1, Some(policy));
    let (acks, completion) = AckSet::root();
    broadcast
        .broadcast(batch_with(1, None, acks))
        .await
        .expect("batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, None, Some(counters.clone()))
            .expect("interaction must build");
    {
        let pending = interaction.next(RuntimeWake::never());
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
    }
    assert_eq!(counters.outstanding_work(), 1);
    drop(interaction);
    assert_eq!(counters.outstanding_work(), 0);
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck("relay interaction dropped collected input".to_string())
    );
}

#[nervix_primitives::test]
async fn dropping_interaction_terminally_resolves_queued_input() {
    let (input, broadcast) = source("events", 1, None);
    let (acks, completion) = AckSet::root();
    broadcast
        .broadcast(batch_with(1, None, acks))
        .await
        .expect("batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
        .expect("interaction must build");

    drop(interaction);

    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck("relay interaction dropped queued input".to_string())
    );
}

#[nervix_primitives::test]
async fn concatenated_batches_preserve_and_complete_every_ack_root() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    let (input, broadcast) = source("events", 2, Some(policy));
    let (first_acks, first_completion) = AckSet::root();
    let (second_acks, second_completion) = AckSet::root();
    broadcast
        .broadcast(batch_with(1, None, first_acks))
        .await
        .expect("first batch must queue");
    broadcast
        .broadcast(batch_with(2, None, second_acks))
        .await
        .expect("second batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
            .expect("interaction must build");
    force_flush.request();

    let RelayInteractionEvent::Batch { batch, .. } =
        event(&mut interaction, RuntimeWake::never()).await
    else {
        panic!("collected batch must be released")
    };
    assert_eq!(batch.message_count(), 2);
    batch.ack_success();
    assert_eq!(first_completion.wait().await, AckOutcome::Ack);
    assert_eq!(second_completion.wait().await, AckOutcome::Ack);
}

#[nervix_primitives::test]
async fn concatenation_failure_preserves_every_ack_root_for_error_handling() {
    let policy = RuntimeInputCollectPolicy {
        interval: std::time::Duration::from_secs(60),
        max_batch_size: None,
    };
    let (input, broadcast) = source("events", 2, Some(policy));
    let (first_acks, first_completion) = AckSet::root();
    let (second_acks, second_completion) = AckSet::root();
    broadcast
        .broadcast(batch_with(1, None, first_acks))
        .await
        .expect("first batch must queue");
    let alternate = alternate_batch(second_acks);
    broadcast
        .broadcast(alternate)
        .await
        .expect("second batch must queue");
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let (force_flush, force_participant) = force_flush_participant(None);
    let mut interaction =
        RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
            .expect("interaction must build");
    force_flush.request();

    let failure = match interaction.next(RuntimeWake::never()).await {
        Ok(_) => panic!("incompatible collected schemas must fail concatenation"),
        Err(failure) => failure,
    };
    let RelayInteractionError::CollectInput { relay } = failure.error.current_context() else {
        panic!(
            "a failed collection must name its relay, got {:?}",
            failure.error.current_context()
        );
    };
    assert_eq!(relay.as_str(), "events");
    assert!(matches!(
        failure.error.downcast_ref::<RelayInputCollectionError>(),
        Some(RelayInputCollectionError::Concatenate)
    ));
    assert!(
        failure
            .error
            .downcast_ref::<crate::runtime::relay_batch::RelayRecordBatchError>()
            .is_some(),
        "the relay batch failure must stay beneath the collection"
    );
    let reason = format!("{:#}", failure.error);
    assert!(
        reason.starts_with(
            "failed to collect input from relay 'events': failed to concatenate collected input: "
        ),
        "unexpected relay interaction failure: {reason}"
    );
    failure.acks.no_ack(reason.clone());
    assert_eq!(
        first_completion.wait().await,
        AckOutcome::NoAck(reason.clone())
    );
    assert_eq!(second_completion.wait().await, AckOutcome::NoAck(reason));
}

#[nervix_primitives::test]
async fn size_triggered_concatenation_failure_preserves_ack_roots() {
    let (first_acks, first_completion) = AckSet::root();
    let (second_acks, second_completion) = AckSet::root();
    let first = batch_with(1, None, first_acks);
    let max_batch_size = first
        .estimated_bytes()
        .checked_add(1)
        .assured("a test batch is far smaller than the u64 byte range");
    let mut collection = RelayInputCollection::new(
        RelayInputCollectionMode::Collect {
            policy: RuntimeInputCollectPolicy {
                interval: std::time::Duration::from_secs(60),
                max_batch_size: Some(max_batch_size),
            },
            domain_clock: test_domain_clock(&domain("relay_interaction")),
            held: nervix_execution::HeldMemory::new()
                .line(nervix_models::HeldMemoryHolder::Buffers),
        },
        None,
    );
    assert!(
        collection
            .push(first)
            .expect("first schema must collect")
            .is_none()
    );

    let failure = match collection.push(alternate_batch(second_acks)) {
        Ok(_) => panic!("size-triggered incompatible schemas must fail concatenation"),
        Err(failure) => failure,
    };
    assert!(matches!(
        failure.error.current_context(),
        RelayInputCollectionError::Concatenate
    ));
    let reason = format!("{:#}", failure.error);
    failure.acks.no_ack(reason.clone());
    assert_eq!(
        first_completion.wait().await,
        AckOutcome::NoAck(reason.clone())
    );
    assert_eq!(second_completion.wait().await, AckOutcome::NoAck(reason));
}

#[test]
fn rejects_empty_and_duplicate_input_sets() {
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let no_inputs = match RelayInteraction::new(Vec::new(), shutdown_rx, None, None) {
        Ok(_) => panic!("empty interaction must fail"),
        Err(error) => error,
    };
    assert!(matches!(
        no_inputs.current_context(),
        RelayInteractionError::NoInputs
    ));

    let (first, _first_broadcast) = source("same", 1, None);
    let (second, _second_broadcast) = source("same", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let duplicate = match RelayInteraction::new(vec![first, second], shutdown_rx, None, None) {
        Ok(_) => panic!("an interaction must refuse a relay declared twice"),
        Err(error) => error,
    };
    assert_eq!(
        duplicate.to_string(),
        "relay interaction input relay 'same' is declared more than once"
    );
}

/// A clock lifecycle whose installation a test stops, so every clock bound from it fails to
/// read the domain time from then on.
fn stoppable_clock() -> DomainClockLifecycle {
    let domain = domain("relay_interaction");
    let lifecycle = DomainClockLifecycle::new(domain.clone());
    lifecycle.synchronize(
        &unpaced_domain_state(domain.as_str()),
        &test_domain_clock_authority(),
    );
    lifecycle
}

/// The generation the unpaced fixture installs.
const STOPPED_GENERATION: u64 = 0;

#[nervix_primitives::test]
async fn an_interaction_whose_collection_clock_stopped_fails_naming_its_relay() {
    let lifecycle = stoppable_clock();
    let relay = RelayName::parse("events").expect("valid relay");
    let broadcast =
        RelayBroadcast::with_capacity(NonZeroUsize::new(1).expect("nonzero test capacity"));
    let input = RelayInteractionInput::collecting(
        relay,
        RelayRuntimeFanIn::new(broadcast.new_receiver()),
        RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        },
        lifecycle
            .bind()
            .expect("the fixture installs an unpaced domain clock"),
        nervix_execution::HeldMemory::new().line(nervix_models::HeldMemoryHolder::Buffers),
    );
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction =
        RelayInteraction::<NoRelayInteractionCommand>::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");
    lifecycle.stop(STOPPED_GENERATION);

    let failure = match interaction.next(RuntimeWake::never()).await {
        Ok(_) => panic!("a collection whose clock stopped cannot release its input"),
        Err(failure) => failure,
    };
    let reason = format!("{:#}", failure.error);
    assert_eq!(
        reason,
        "failed to collect input from relay 'events': could not read the domain clock while \
         releasing input: domain 'relay_interaction' clock generation 0 is stopped"
    );
    assert!(!failure.error.current_context().is_wake_timing());
}

#[nervix_primitives::test]
async fn collected_input_whose_clock_stopped_fails_with_every_held_ack() {
    let lifecycle = stoppable_clock();
    let mut collection = RelayInputCollection::new(
        RelayInputCollectionMode::Collect {
            policy: RuntimeInputCollectPolicy {
                interval: std::time::Duration::from_secs(60),
                max_batch_size: None,
            },
            domain_clock: lifecycle
                .bind()
                .expect("the fixture installs an unpaced domain clock"),
            held: nervix_execution::HeldMemory::new()
                .line(nervix_models::HeldMemoryHolder::Buffers),
        },
        None,
    );
    let (acks, completion) = AckSet::root();
    let collected = collection
        .push(batch_with(1, None, acks))
        .expect("a running clock collects the batch");
    assert!(collected.is_none(), "the batch waits for its interval");
    lifecycle.stop(STOPPED_GENERATION);

    let (refused_acks, refused_completion) = AckSet::root();
    let refused = match collection.push(batch_with(2, None, refused_acks)) {
        Ok(_) => panic!("a collection whose clock stopped cannot hold another batch"),
        Err(failure) => failure,
    };
    assert!(matches!(
        refused.error.current_context(),
        RelayInputCollectionError::CollectClock
    ));
    let refused_reason = format!("{:#}", refused.error);
    refused.acks.no_ack(refused_reason.clone());
    assert_eq!(
        refused_completion.wait().await,
        AckOutcome::NoAck(refused_reason)
    );

    let failure = match collection.take_due() {
        Ok(_) => panic!("a collection whose clock stopped cannot release its input"),
        Err(failure) => failure,
    };
    assert!(matches!(
        failure.error.current_context(),
        RelayInputCollectionError::ReleaseClock
    ));
    assert!(failure.error.contains::<DomainClockAccessError>());
    let reason = format!("{:#}", failure.error);
    failure.acks.no_ack(reason.clone());
    assert_eq!(completion.wait().await, AckOutcome::NoAck(reason));
}

#[nervix_primitives::test]
async fn a_wake_its_clock_cannot_resolve_fails_as_wake_timing() {
    let lifecycle = stoppable_clock();
    let clock = lifecycle
        .bind()
        .expect("the fixture installs an unpaced domain clock");
    let now = clock
        .snapshot()
        .expect("a running clock reads the domain time")
        .now();
    let due_at = now
        .checked_add(std::time::Duration::from_secs(60))
        .expect("one minute after now is a timestamp");
    let wake = RuntimeWake::never().with_buffer(
        &clock,
        BranchBufferDeadline::Logical(clock.deadline_at(due_at)),
    );
    let (input, _broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let mut interaction =
        RelayInteraction::<NoRelayInteractionCommand>::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");
    lifecycle.stop(STOPPED_GENERATION);

    let failure = match interaction.next(wake).await {
        Ok(_) => panic!("a wake whose clock stopped cannot be resolved"),
        Err(failure) => failure,
    };
    assert!(failure.error.current_context().is_wake_timing());
    assert!(failure.error.contains::<DomainClockAccessError>());
}

/// A relay's collection over its own line of held memory, without quiesce counters.
fn collection(
    policy: RuntimeInputCollectPolicy,
    held: nervix_execution::HeldLine,
) -> RelayInputCollection {
    RelayInputCollection::new(
        RelayInputCollectionMode::Collect {
            policy,
            domain_clock: test_domain_clock(&domain("relay_interaction")),
            held,
        },
        None,
    )
}

/// The tenant a released batch belongs to and the values of its rows, in their order.
fn released(batch: &RelayRecordBatch) -> (String, Vec<i64>) {
    let Some(key) = batch.key.as_ref() else {
        panic!("a collected parametrized batch keeps its branch");
    };
    let Some(RuntimeValue::String(tenant)) = key.field_value("tenant") else {
        panic!("the test branch key holds a STRING tenant");
    };
    let rows = usize::try_from(batch.message_count()).expect("a test batch count fits usize");
    let values = (0..rows)
        .map(|row| {
            let record = batch.runtime_row(row).expect("the counted row exists");
            let Ok(Some(RuntimeValue::I64(value))) = record.value("value") else {
                panic!("test value must be I64")
            };
            value
        })
        .collect();
    (tenant.clone(), values)
}

fn tenant_batch(value: i64, tenant: &str) -> RelayRecordBatch {
    batch_with(value, branch(tenant), AckSet::empty())
}

#[test]
fn one_deadline_times_every_branch_of_a_relay() {
    let memory = nervix_execution::HeldMemory::new();
    let mut collection = collection(
        RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        },
        memory.line(nervix_models::HeldMemoryHolder::Buffers),
    );
    for (value, tenant) in [(1, "alpha"), (2, "beta"), (3, "gamma")] {
        let collected = collection
            .push(tenant_batch(value, tenant))
            .expect("the running clock collects the batch");
        assert!(collected.is_none(), "no size boundary is declared");
    }

    assert!(
        collection.deadline().is_some(),
        "the relay's input waits on one timer, started by its first batch"
    );
}

#[test]
fn a_size_boundary_reached_across_branches_releases_every_branch() {
    let memory = nervix_execution::HeldMemory::new();
    let one_batch = tenant_batch(1, "alpha").estimated_bytes();
    let mut collection = collection(
        RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: Some(
                one_batch
                    .checked_add(1)
                    .expect("a one-row batch is far below u64"),
            ),
        },
        memory.line(nervix_models::HeldMemoryHolder::Buffers),
    );
    assert!(
        collection
            .push(tenant_batch(1, "alpha"))
            .expect("the running clock collects the batch")
            .is_none(),
        "one branch's batch stays below the relay's boundary"
    );
    let first = collection
        .push(tenant_batch(2, "beta"))
        .expect("the running clock collects the batch")
        .expect("two branches together reach the relay's boundary");
    assert_eq!(released(&first), ("alpha".to_string(), vec![1]));

    let second = collection
        .take_due()
        .expect("the running clock reads the release")
        .expect("the other branch left with the same boundary, before its timer");
    assert_eq!(released(&second.batch), ("beta".to_string(), vec![2]));
    assert!(
        collection
            .take_due()
            .expect("the running clock reads the release")
            .is_none()
    );
    assert!(collection.deadline().is_none());
}

#[test]
fn released_branches_leave_in_first_appearance_with_their_rows_in_order() {
    let memory = nervix_execution::HeldMemory::new();
    let mut collection = collection(
        RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        },
        memory.line(nervix_models::HeldMemoryHolder::Buffers),
    );
    for (value, tenant) in [
        (1, "gamma"),
        (2, "alpha"),
        (3, "gamma"),
        (4, "beta"),
        (5, "alpha"),
    ] {
        collection
            .push(tenant_batch(value, tenant))
            .expect("the running clock collects the batch");
    }
    let take = |collection: &mut RelayInputCollection| {
        collection
            .take_any()
            .expect("collected batches of one schema concatenate")
            .map(|taken| released(&taken.batch))
    };

    assert_eq!(
        take(&mut collection),
        Some(("gamma".to_string(), vec![1, 3]))
    );
    // A batch arriving while the release goes out follows every batch released before it.
    collection
        .push(tenant_batch(6, "gamma"))
        .expect("the running clock collects the batch");
    assert_eq!(
        take(&mut collection),
        Some(("alpha".to_string(), vec![2, 5]))
    );
    assert_eq!(take(&mut collection), Some(("beta".to_string(), vec![4])));
    assert_eq!(take(&mut collection), Some(("gamma".to_string(), vec![6])));
    assert_eq!(take(&mut collection), None);
}

#[test]
fn released_branches_count_as_held_until_each_leaves() {
    let memory = nervix_execution::HeldMemory::new();
    let holder = nervix_models::HeldMemoryHolder::Buffers;
    let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
    let mut collection = RelayInputCollection::new(
        RelayInputCollectionMode::Collect {
            policy: RuntimeInputCollectPolicy {
                interval: std::time::Duration::from_secs(60),
                max_batch_size: None,
            },
            domain_clock: test_domain_clock(&domain("relay_interaction")),
            held: memory.line(holder),
        },
        Some(counters.clone()),
    );
    let alpha = tenant_batch(1, "alpha");
    let beta = tenant_batch(2, "beta");
    let beta_bytes = beta.held_bytes();
    let carried = alpha
        .held_bytes()
        .checked_add(beta_bytes)
        .expect("two one-row batches fit u64");
    for batch in [alpha, beta] {
        collection
            .push(batch)
            .expect("the running clock collects the batch");
    }
    let held = |memory: &nervix_execution::HeldMemory| {
        memory
            .report()
            .bytes_of(holder)
            .expect("a report lists every kind of holder")
    };
    assert_eq!(held(&memory), carried);
    assert_eq!(counters.outstanding_work(), 2);

    let first = collection
        .take_any()
        .expect("collected batches of one schema concatenate")
        .expect("the collection holds two branches");
    assert_eq!(released(&first.batch).0, "alpha");
    assert_eq!(
        held(&memory),
        beta_bytes,
        "the branch still waiting to leave stays on the collection's line"
    );
    assert_eq!(counters.outstanding_work(), 2);

    drop(first);
    assert_eq!(counters.outstanding_work(), 1);
    let second = collection
        .take_any()
        .expect("collected batches of one schema concatenate")
        .expect("the second branch is still released");
    assert_eq!(released(&second.batch).0, "beta");
    assert_eq!(held(&memory), 0);
    assert_eq!(counters.outstanding_work(), 1);
    drop(second);
    assert_eq!(counters.outstanding_work(), 0);
}

#[nervix_primitives::test]
async fn completing_a_force_flush_releases_quiesce_work_before_notifying_completion() {
    use std::{
        future::Future as _,
        task::{Context, Wake, Waker},
    };

    use nervix_primitives::sync::{StdArc, blocking};

    #[derive(Debug, PartialEq, Eq)]
    struct FlushCompletionSnapshot {
        admitted_work: usize,
        force_flush_obligations: usize,
    }

    struct ObserveFlushCompletion {
        counters: nervix_primitives::sync::Arc<NodeQuiesceCounters>,
        observed: blocking::Mutex<Vec<FlushCompletionSnapshot>>,
    }

    impl Wake for ObserveFlushCompletion {
        fn wake(self: StdArc<Self>) {
            self.observed.lock().push(FlushCompletionSnapshot {
                admitted_work: self.counters.admitted_work(),
                force_flush_obligations: self.counters.force_flush_obligations(),
            });
        }
    }

    let (input, _broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
    let (force_flush, force_participant) = force_flush_participant(Some(counters.clone()));
    let mut interaction = RelayInteraction::<NoRelayInteractionCommand>::new(
        vec![input],
        shutdown_rx,
        Some(force_participant),
        Some(counters.clone()),
    )
    .assured("interaction must build");

    force_flush.request();
    let (event, work) = interaction
        .next(RuntimeWake::never())
        .await
        .assured("interaction must deliver force flush")
        .into_parts();
    assert!(
        work.is_none(),
        "force flush carries its own quiesce guard so completion drops it first"
    );
    assert_eq!(counters.admitted_work(), 1);
    assert_eq!(counters.force_flush_obligations(), 1);

    let observer = force_flush.observe_completions();
    let probe = StdArc::new(ObserveFlushCompletion {
        counters: counters.clone(),
        observed: blocking::Mutex::new(Vec::new()),
    });
    let waker = Waker::from(probe.clone());
    let mut notified = std::pin::pin!(observer.signal().notified());
    assert!(
        notified
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending(),
        "completion has not been notified yet"
    );

    let RelayInteractionEvent::ForceFlush(flush) = event else {
        panic!("expected force-flush event");
    };
    assert!(flush.complete());
    assert_eq!(
        *probe.observed.lock(),
        vec![FlushCompletionSnapshot {
            admitted_work: 0,
            force_flush_obligations: 0,
        }],
        "quiesce work must already be released when force-flush completion wakes observers"
    );
    drop(work);

    // Dropping an uncompleted flush also releases its quiesce work guard.
    force_flush.request();
    let (event, _work) = interaction
        .next(RuntimeWake::never())
        .await
        .assured("interaction must deliver second force flush")
        .into_parts();
    assert_eq!(counters.admitted_work(), 1);
    drop(event);
    assert_eq!(counters.admitted_work(), 0);
}

#[nervix_primitives::test]
async fn polling_an_empty_relay_interaction_never_pulses_admitted_work() {
    use std::task::{Context, Wake, Waker};

    use nervix_primitives::sync::{
        StdArc,
        atomic::{AtomicUsize, Ordering},
    };

    struct CountWakeups(AtomicUsize);
    impl Wake for CountWakeups {
        fn wake(self: StdArc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let (input, _broadcast) = source("events", 1, None);
    let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
    let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
    let mut interaction = RelayInteraction::<NoRelayInteractionCommand>::new(
        vec![input],
        shutdown_rx,
        None,
        Some(counters.clone()),
    )
    .assured("interaction must build");

    let observer = counters.admitted_count().observe();
    let wakeups = StdArc::new(CountWakeups(AtomicUsize::new(0)));
    let waker = Waker::from(wakeups.clone());
    let mut notified = std::pin::pin!(observer.signal().notified());
    assert!(
        std::future::Future::poll(notified.as_mut(), &mut Context::from_waker(&waker)).is_pending()
    );

    {
        let pending = interaction.next(RuntimeWake::never());
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
    }
    assert_eq!(counters.admitted_work(), 0);
    assert_eq!(
        wakeups.0.load(Ordering::Relaxed),
        0,
        "polling an empty interaction must not pulse admitted_work or wake drain observers"
    );
}
