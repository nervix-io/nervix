//! An attempt to make row writes that the host cuts short, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a write is made once however its attempt ends: a stop deadline that
//!   cuts the attempt before, while or after the destination takes the write leaves it to go out
//!   again under its own key with its own content, a destination that recognizes the key therefore
//!   takes every row once, and no source is acknowledged before the destination holds its row.
//! - **Depends on.** The production adapter, projection and buffer, a modeled destination task that
//!   takes each key once, acknowledgement sets and the server Shuttle runner.
//! - **Must not know.** Which connector makes a write, or how the emitter task schedules its attempts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use arrow_array::cast::AsArray as _;
use nervix_connector::{EmitterFinish, EmitterFinishResult, EmitterWriteResult};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{ClickHouseEmitterEntity, ConnectorKind, EmitterEntityKind};
use nervix_primitives::{
    sync::{StdArc, blocking::Mutex, mpsc, oneshot},
    unmodeled::sync::atomic::{AtomicBool, Ordering},
};
use nervix_recovery::NoReceiver as _;

use super::*;
use crate::runtime::test_fixtures::{
    acknowledged_batch, emitter_context, input_schema, values_projection,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The values of the modeled rows, one source message each.
const VALUES: [i64; 3] = [0, 1, 2];

/// One write on its way to the modeled destination.
struct SentWrite {
    key: EmitterRowWriteKey,
    values: Vec<i64>,
    taken: oneshot::Sender<()>,
}

/// An emitter that makes writes of two rows and waits for the destination's answer to each.
struct ModeledEmitter {
    destination: mpsc::Sender<SentWrite>,
}

#[async_trait]
impl EmitterLifecycle for ModeledEmitter {
    fn kind(&self) -> EmitterEntityKind {
        EmitterEntityKind::ClickHouse(ClickHouseEmitterEntity::Table)
    }

    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RowWriteEmitter for ModeledEmitter {
    async fn prepare(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> EmitterWriteResult<RowWritePreparation> {
        let mut prepared = RowWritePreparation::default();
        for write in rows.members().chunks(2) {
            prepared.writes.push(PreparedRowWrite {
                members: write.iter().map(|member| rows.position(*member)).collect(),
            });
        }
        Ok(prepared)
    }

    async fn publish(&mut self, writes: Vec<EmitterRowWrite<'_>>) -> RowWriteOutcome {
        let mut outcome = RowWriteOutcome::with_capacity(writes.len());
        for write in writes {
            nervix_primitives::task::consume_budget().await;
            let mut values = Vec::new();
            for carrier in &write.rows.carriers {
                let column = carrier
                    .batch
                    .column(0)
                    .as_primitive::<arrow_array::types::Int64Type>();
                values.extend(carrier.selected_rows.iter().map(|row| column.value(*row)));
            }
            let (taken, answer) = oneshot::channel();
            self.destination
                .send(SentWrite {
                    key: write.key,
                    values,
                    taken,
                })
                .await
                .assured("the modeled destination outlives the emitter");
            answer
                .await
                .assured("the modeled destination answers every write it takes");
            outcome.answer(write.id, RowWriteAnswer::Delivered);
        }
        outcome
    }
}

/// A stop deadline cuts the first attempt at any point, and the next attempt finishes the work. The
/// destination takes each key once, so it holds every row once exactly when the write that was cut
/// goes out again under the key and with the rows it had.
fn an_attempt_cut_short_leaves_every_row_to_be_written_once() {
    shuttle::future::block_on(async {
        let (batch, completions) = acknowledged_batch(&VALUES, 10);
        let held = StdArc::new([const { AtomicBool::new(false) }; VALUES.len()]);
        let mut observers = Vec::with_capacity(completions.len());
        for (row, completion) in completions.into_iter().enumerate() {
            let held = held.clone();
            observers.push(nervix_primitives::task::spawn(async move {
                let outcome = completion.wait().await;
                assert!(
                    held[row].load(Ordering::SeqCst),
                    "a source is acknowledged only once the destination holds its row"
                );
                outcome
            }));
        }

        let table = StdArc::new(Mutex::new(BTreeMap::<EmitterRowWriteKey, Vec<i64>>::new()));
        let (destination, mut arriving) = mpsc::channel::<SentWrite>(1);
        let written = table.clone();
        let destination_task = nervix_primitives::task::spawn(async move {
            while let Some(write) = arriving.recv().await {
                nervix_primitives::task::consume_budget().await;
                for value in &write.values {
                    let row = usize::try_from(*value).assured("the modeled values count from zero");
                    held[row].store(true, Ordering::SeqCst);
                }
                let known = written
                    .lock()
                    .entry(write.key)
                    .or_insert_with(|| write.values.clone())
                    .clone();
                assert_eq!(
                    known, write.values,
                    "a repeated key carries the rows it first carried"
                );
                nervix_primitives::task::yield_now().await;
                write
                    .taken
                    .send(())
                    .means_peer_left("the stop deadline cut the attempt that waited for this");
            }
        });

        let (cut, deadline) = oneshot::channel::<()>();
        let emitter = nervix_primitives::task::spawn(async move {
            let context = emitter_context();
            let mut buffer = EmitterBatchBuffer::new(
                &context,
                &FlushPolicy::Immediate,
                Arc::new(EmitterBufferedMessages::default()),
            );
            buffer
                .retain_without_cadence(batch)
                .assured("the modeled buffer has a flush policy");
            let mut connector = MappedRowWriteEmitter::new(
                Box::new(ModeledEmitter { destination }),
                values_projection(
                    ConnectorKind::ClickHouse,
                    &input_schema(),
                    &[("value", "input.value")],
                ),
            );
            nervix_primitives::select! {
                biased;
                _ = deadline => {}
                published = connector.publish_batches(&context, buffer.publication_mut()) => {
                    published.assured("the modeled destination confirms every write");
                }
            }
            connector
                .publish_batches(&context, buffer.publication_mut())
                .await
                .assured("the modeled destination confirms every write");
            assert_eq!(
                buffer.pending()[0].resolved_rows(),
                [true; VALUES.len()],
                "the attempt after the cut one finishes every row"
            );
        });
        let stopper = nervix_primitives::task::spawn(async move {
            nervix_primitives::task::yield_now().await;
            cut.send(())
                .means_peer_left("the first attempt finished before its stop deadline");
        });

        emitter.await.assured(MODEL_TASK_JOINS);
        stopper.await.assured(MODEL_TASK_JOINS);
        destination_task.await.assured(MODEL_TASK_JOINS);
        for observer in observers {
            assert_eq!(observer.await.assured(MODEL_TASK_JOINS), AckOutcome::Ack);
        }
        let mut rows = Vec::new();
        for values in table.lock().values() {
            rows.extend(values.iter().copied());
        }
        rows.sort_unstable();
        assert_eq!(rows, VALUES, "the destination holds every row once");
    });
}

#[test]
fn shuttle_an_attempt_cut_short_leaves_every_row_to_be_written_once() {
    check_interleavings(an_attempt_cut_short_leaves_every_row_to_be_written_once);
}
