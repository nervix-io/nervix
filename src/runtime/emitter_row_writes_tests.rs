//! The writes a row write emitter makes whole or not at all, from the emitter's buffer to the
//! destination's answers.
//!
//! Layer: test harness.
//! - **Owns.** Owner tests of what every answer does to the rows of a write, of what a repeated
//!   write carries, and of what the host keeps of one, and a property over a model of a table that
//!   recognizes a repeated key behind a connection that loses requests and answers.
//! - **Depends on.** The production adapter, projection and buffer, the scripted emitter, and the
//!   emitter's interaction metrics and held memory.
//! - **Must not know.** Any connector, the registry or the grammar.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::collections::BTreeMap;

use arrow_array::cast::AsArray as _;
use futures_util::FutureExt as _;
use nervix_connector::{EmitterFinish, EmitterFinishResult, EmitterWriteError, EmitterWriteResult};
use nervix_connector_fake::{
    CarrierSelection, EmitterObservations, FakeEmitter, PublishAnswer, RecordedCarrier,
    RecordedRowWrite, RowWrites, WriteAnswer, WritePlanning,
};
use nervix_models::{ConnectorKind, EmitterEntityKind, HeldMemoryHolder};
use nervix_primitives::sync::blocking::Mutex;

use super::*;
use crate::runtime::{
    internal_batch::GiveUpClock,
    test_fixtures::{
        acknowledged_batch, acknowledged_batch_from, emitter_context, input_schema,
        node_worker_stack::on_a_node_worker_stack, values_projection,
    },
};

/// The most writes one scripted call is handed, or the most rows one write carries.
fn count(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).assured("the fixture counts at least one")
}

fn selected(batch_index: usize, rows: &[usize]) -> CarrierSelection {
    CarrierSelection {
        batch_index,
        rows: rows.to_vec(),
    }
}

fn position(batch_index: usize, row_index: usize) -> EmitterRecordPosition {
    EmitterRecordPosition {
        batch_index,
        row_index,
    }
}

/// The values one mapped row carries: its source value, and an identifier each evaluation of the
/// mapping draws anew.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WrittenRow {
    value: i64,
    drawn: String,
}

fn written_rows(batch: &RecordBatch, rows: &[usize]) -> Vec<WrittenRow> {
    let values = batch
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>();
    let drawn = batch.column(1).as_string::<i32>();
    let mut written = Vec::with_capacity(rows.len());
    for row in rows {
        written.push(WrittenRow {
            value: values.value(*row),
            drawn: drawn.value(*row).to_string(),
        });
    }
    written
}

/// The values of every row one recorded write carried, in order.
fn contents(write: &RecordedRowWrite) -> Vec<WrittenRow> {
    let mut written = Vec::new();
    for RecordedCarrier { batch, rows, .. } in &write.rows.carriers {
        written.extend(written_rows(batch, rows));
    }
    written
}

/// A mapping whose second column differs at every evaluation, so a write that was mapped again is
/// told from one that was kept.
fn drawing_projection() -> MappedValuesProjection {
    values_projection(
        ConnectorKind::Snowflake,
        &input_schema(),
        &[("value", "input.value"), ("drawn", "uuid_v4()")],
    )
}

/// A row write adapter over the scripted emitter, and the buffer whose rows it writes.
struct Fixture {
    context: EmitterConnectorContext,
    buffer: EmitterBatchBuffer,
    connector: MappedRowWriteEmitter,
    observations: Arc<Mutex<EmitterObservations<Vec<RecordedRowWrite>>>>,
}

impl Fixture {
    fn new<const ANSWERS: usize>(
        planning: WritePlanning,
        script: [PublishAnswer; ANSWERS],
        projection: MappedValuesProjection,
    ) -> Self {
        let context = emitter_context();
        let mut emitter = FakeEmitter::<RowWrites>::new(script);
        emitter.preparation = planning;
        let observations = emitter.observations();
        Self {
            buffer: empty_buffer(&context),
            context,
            connector: MappedRowWriteEmitter::new(Box::new(emitter), projection),
            observations,
        }
    }

    /// Buffers one more batch of `values`, and returns the completions of its rows in order.
    fn arrive(&mut self, values: &[i64]) -> Vec<AckCompletion> {
        let (batch, completions) = acknowledged_batch(values, 10);
        self.buffer
            .retain_without_cadence(batch)
            .assured("the fixture buffer has an initialized immediate flush policy");
        completions
    }

    async fn publish(&mut self) -> EmitterRuntimeResult<()> {
        self.connector
            .publish_batches(&self.context, self.buffer.publication_mut())
            .await
    }

    /// The source rows of every write of every call.
    fn selections(&self) -> Vec<Vec<Vec<CarrierSelection>>> {
        self.observations.lock().selections()
    }

    fn keys(&self) -> Vec<Vec<EmitterRowWriteKey>> {
        self.observations.lock().keys()
    }

    /// The values every write of every call carried.
    fn contents(&self) -> Vec<Vec<Vec<WrittenRow>>> {
        let mut calls = Vec::new();
        for call in &self.observations.lock().writes {
            calls.push(call.iter().map(contents).collect());
        }
        calls
    }

    fn pending_rows(&self) -> Vec<Vec<usize>> {
        let mut pending = Vec::new();
        for batch in self.buffer.pending() {
            pending.push(batch.pending_record_rows());
        }
        pending
    }

    fn resolved_rows(&self) -> Vec<Vec<bool>> {
        let mut resolved = Vec::new();
        for batch in self.buffer.pending() {
            resolved.push(batch.resolved_rows());
        }
        resolved
    }

    #[track_caller]
    fn assert_counted_unanswered(&self, records: u64) {
        let expected = format!("total={records}");
        let lines = self.context.interactions.describe_lines();
        assert!(
            lines.iter().any(|line| {
                line.starts_with("nervix_emitter_records_unanswered_total{")
                    && line.ends_with(&expected)
            }),
            "{records} records count as unanswered: {lines:?}"
        );
    }
}

fn empty_buffer(context: &EmitterConnectorContext) -> EmitterBatchBuffer {
    EmitterBatchBuffer::new(
        context,
        &FlushPolicy::Immediate,
        Arc::new(EmitterBufferedMessages::default()),
    )
}

/// What the emitters of the fixture's node hold, by the node's own count.
fn held_by_emitters(context: &EmitterConnectorContext) -> u64 {
    context
        .executor
        .held_memory()
        .report()
        .bytes_of(HeldMemoryHolder::Emitters)
        .assured("a report lists every kind of holder")
}

/// A write nobody answered for goes out again under its own key, with the rows and the values it
/// had: an identifier its mapping drew stays the same. Rows buffered since then wait for a write of
/// their own.
#[nervix_primitives::test]
async fn a_write_without_an_answer_goes_out_again_exactly_as_it_was() {
    let mut fixture = Fixture::new(
        WritePlanning::default(),
        [
            PublishAnswer::Writes(vec![WriteAnswer::Unanswered]),
            PublishAnswer::ConfirmAll,
            PublishAnswer::ConfirmAll,
        ],
        drawing_projection(),
    );
    let mut completions = fixture.arrive(&[1, 2]);

    let failed = fixture
        .publish()
        .await
        .expect_err("nobody answered for the write");
    assert!(emitter_publish_error_is_retryable(&failed));
    assert_eq!(fixture.resolved_rows(), [[false, false]]);
    assert_eq!(
        fixture.pending_rows(),
        [Vec::<usize>::new()],
        "the write still carries both rows, so no attempt plans them again"
    );

    completions.extend(fixture.arrive(&[3]));
    fixture.publish().await.expect("both writes are confirmed");

    assert_eq!(
        fixture.selections(),
        vec![
            vec![vec![selected(0, &[0, 1])]],
            vec![vec![selected(0, &[0, 1])]],
            vec![vec![selected(1, &[0])]],
        ]
    );
    let keys = fixture.keys();
    assert_eq!(keys[0], keys[1], "the same write keeps its key");
    assert_ne!(keys[1], keys[2], "another write has another key");
    let contents = fixture.contents();
    assert_eq!(
        contents[0], contents[1],
        "the same key carries the same content"
    );
    assert_eq!(
        fixture.observations.lock().preparations,
        2,
        "each run is planned once"
    );
    fixture.assert_counted_unanswered(2);
    for completion in completions {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
}

/// A write the emitter knows it did not make leaves nothing behind: its rows are mapped and planned
/// again together with the rows buffered since then, under a key of the new write.
#[nervix_primitives::test]
async fn a_write_that_was_not_made_is_planned_again_with_the_rows_buffered_since() {
    let mut fixture = Fixture::new(
        WritePlanning::default(),
        [
            PublishAnswer::Writes(vec![WriteAnswer::NotWritten]),
            PublishAnswer::ConfirmAll,
        ],
        drawing_projection(),
    );
    let mut completions = fixture.arrive(&[1, 2]);

    let failed = fixture
        .publish()
        .await
        .expect_err("the emitter did not make its write");
    assert!(emitter_publish_error_is_retryable(&failed));
    assert_eq!(fixture.pending_rows(), [[0, 1]]);
    assert!(fixture.buffer.publication_mut().row_writes.is_empty());

    completions.extend(fixture.arrive(&[3]));
    fixture.publish().await.expect("the write is confirmed");

    assert_eq!(
        fixture.selections(),
        vec![
            vec![vec![selected(0, &[0, 1])]],
            vec![vec![selected(0, &[0, 1]), selected(1, &[0])]],
        ]
    );
    let keys = fixture.keys();
    assert_ne!(keys[0], keys[1]);
    fixture.assert_counted_unanswered(0);
    for completion in completions {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
}

/// The rows a refusal names go to the emitter's error arms, and every other row of the write goes
/// out at once in one new write that carries the values it already had.
#[test]
fn the_rows_a_refusal_names_are_rejected_and_the_others_go_out_in_one_new_write() {
    on_a_node_worker_stack(async {
        let mut fixture = Fixture::new(
            WritePlanning::default(),
            [
                PublishAnswer::Writes(vec![WriteAnswer::RefuseRows(vec![3, 1])]),
                PublishAnswer::ConfirmAll,
            ],
            drawing_projection(),
        );
        let mut completions = fixture.arrive(&[1, 2, 3]);
        completions.extend(fixture.arrive(&[4, 5]));

        fixture
            .publish()
            .await
            .expect("the other rows are confirmed");

        assert_eq!(
            fixture.selections(),
            vec![
                vec![vec![selected(0, &[0, 1, 2]), selected(1, &[0, 1])]],
                vec![vec![selected(0, &[0, 2]), selected(1, &[1])]],
            ]
        );
        let keys = fixture.keys();
        assert_ne!(keys[0], keys[1], "other content has another key");
        let contents = fixture.contents();
        let first = &contents[0][0];
        assert_eq!(
            contents[1][0],
            [first[0].clone(), first[2].clone(), first[4].clone()],
            "a row keeps the values mapped for it"
        );
        let mut outcomes = Vec::new();
        for completion in completions {
            outcomes.push(completion.wait().await);
        }
        let refused = AckOutcome::NoAck("refused row".to_string());
        assert_eq!(
            outcomes,
            [
                AckOutcome::Ack,
                refused.clone(),
                AckOutcome::Ack,
                refused,
                AckOutcome::Ack
            ]
        );
    });
}

/// A refusal that names no row is narrowed down to the row that causes it: the write becomes two
/// halves, each under its own key, and only a write of one row rejects it. The rows go out in their
/// order throughout.
#[test]
fn a_refused_write_is_halved_until_the_refused_row_is_alone() {
    on_a_node_worker_stack(async {
        let script = [
            WriteAnswer::Refuse,
            WriteAnswer::Deliver,
            WriteAnswer::Refuse,
            WriteAnswer::Deliver,
            WriteAnswer::Refuse,
            WriteAnswer::Refuse,
            WriteAnswer::Deliver,
        ]
        .map(|answer| PublishAnswer::Writes(vec![answer]));
        let mut fixture = Fixture::new(WritePlanning::default(), script, drawing_projection());
        let mut completions = fixture.arrive(&[1, 2, 3]);
        completions.extend(fixture.arrive(&[4, 5]));

        fixture
            .publish()
            .await
            .expect("every row but the refused one is confirmed");

        assert_eq!(
            fixture.selections(),
            vec![
                vec![vec![selected(0, &[0, 1, 2]), selected(1, &[0, 1])]],
                vec![vec![selected(0, &[0, 1])]],
                vec![vec![selected(0, &[2]), selected(1, &[0, 1])]],
                vec![vec![selected(0, &[2])]],
                vec![vec![selected(1, &[0, 1])]],
                vec![vec![selected(1, &[0])]],
                vec![vec![selected(1, &[1])]],
            ]
        );
        let mut keys = BTreeSet::new();
        for call in fixture.keys() {
            keys.extend(call);
        }
        assert_eq!(keys.len(), 7, "each smaller write has a key of its own");
        let contents = fixture.contents();
        let first = &contents[0][0];
        assert_eq!(contents[1][0], first[..2]);
        assert_eq!(contents[6][0], first[4..]);
        let mut outcomes = Vec::new();
        for completion in completions {
            outcomes.push(completion.wait().await);
        }
        assert_eq!(
            outcomes,
            [
                AckOutcome::Ack,
                AckOutcome::Ack,
                AckOutcome::Ack,
                AckOutcome::NoAck("refused write".to_string()),
                AckOutcome::Ack
            ]
        );
    });
}

/// Confirmed writes stay settled on both sides of one without an answer, which goes out again
/// alone: neither they nor the rows planned after it are handed over beside it.
#[nervix_primitives::test]
async fn a_write_without_an_answer_goes_out_again_alone_and_confirmed_ones_never_do() {
    let mut fixture = Fixture::new(
        WritePlanning {
            rows: count(1),
            outstanding: count(3),
            foreign_row: false,
        },
        [
            PublishAnswer::Writes(vec![
                WriteAnswer::Deliver,
                WriteAnswer::Unanswered,
                WriteAnswer::Deliver,
            ]),
            PublishAnswer::ConfirmAll,
            PublishAnswer::ConfirmAll,
        ],
        drawing_projection(),
    );
    let completions = fixture.arrive(&[1, 2, 3, 4, 5]);

    let failed = fixture
        .publish()
        .await
        .expect_err("nobody answered for the second write");
    assert!(emitter_publish_error_is_retryable(&failed));
    assert_eq!(fixture.resolved_rows(), [[true, false, true, false, false]]);
    assert_eq!(
        fixture.pending_rows(),
        [[3, 4]],
        "the writes that were not handed over yet are forgotten"
    );
    fixture.assert_counted_unanswered(1);

    fixture.publish().await.expect("the rest is confirmed");

    assert_eq!(
        fixture.selections(),
        vec![
            vec![
                vec![selected(0, &[0])],
                vec![selected(0, &[1])],
                vec![selected(0, &[2])],
            ],
            vec![vec![selected(0, &[1])]],
            vec![vec![selected(0, &[3])], vec![selected(0, &[4])]],
        ]
    );
    let keys = fixture.keys();
    assert_eq!(keys[0][1], keys[1][0]);
    fixture.assert_counted_unanswered(1);
    for completion in completions {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
}

/// An attempt the host ends before its answer comes may have sent the write it handed over, so
/// that write stays, while a write that was only planned leaves its rows pending.
#[nervix_primitives::test]
async fn an_attempt_cut_short_keeps_the_write_it_handed_over_and_forgets_the_planned_ones() {
    let mut fixture = Fixture::new(
        WritePlanning {
            rows: count(1),
            ..WritePlanning::default()
        },
        [
            PublishAnswer::NeverAnswer,
            PublishAnswer::ConfirmAll,
            PublishAnswer::ConfirmAll,
        ],
        drawing_projection(),
    );
    let completions = fixture.arrive(&[1, 2]);

    assert!(
        fixture.publish().now_or_never().is_none(),
        "the destination never answers"
    );
    assert_eq!(fixture.pending_rows(), [[1]]);
    fixture.assert_counted_unanswered(1);

    fixture
        .publish()
        .await
        .expect("the next attempt is confirmed");

    assert_eq!(
        fixture.selections(),
        vec![
            vec![vec![selected(0, &[0])]],
            vec![vec![selected(0, &[0])]],
            vec![vec![selected(0, &[1])]],
        ]
    );
    let keys = fixture.keys();
    assert_eq!(keys[0], keys[1]);
    assert_eq!(fixture.contents()[0], fixture.contents()[1]);
    for completion in completions {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
}

/// Giving a batch up takes every batch its write shares rows with, and a later write follows its
/// own batch to its new place.
#[nervix_primitives::test]
async fn giving_a_batch_up_takes_its_write_and_moves_the_others_whole() {
    let mut fixture = Fixture::new(
        WritePlanning {
            rows: count(3),
            outstanding: count(2),
            foreign_row: false,
        },
        [
            PublishAnswer::Writes(vec![WriteAnswer::Unanswered, WriteAnswer::Unanswered]),
            PublishAnswer::ConfirmAll,
        ],
        drawing_projection(),
    );
    let mut given_up_rows = fixture.arrive(&[1, 2]);
    given_up_rows.extend(fixture.arrive(&[3]));
    let kept_rows = fixture.arrive(&[4, 5]);
    let failed = fixture
        .publish()
        .await
        .expect_err("nobody answered for either write");
    assert!(emitter_publish_error_is_retryable(&failed));

    fixture.buffer.publication_mut().batches[0].give_up_now();
    let given_up = fixture.buffer.take_given_up(GiveUpClock::now()).await;
    assert_eq!(given_up.len(), 2, "the first write carries rows of both");
    fixture
        .publish()
        .await
        .expect("the write that is left is confirmed");

    assert_eq!(
        fixture.selections(),
        vec![
            vec![
                vec![selected(0, &[0, 1]), selected(1, &[0])],
                vec![selected(2, &[0, 1])],
            ],
            vec![vec![selected(0, &[0, 1])]],
        ]
    );
    let keys = fixture.keys();
    assert_eq!(keys[0][1], keys[1][0]);
    assert_eq!(fixture.contents()[0][1], fixture.contents()[1][0]);
    for completion in kept_rows {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
    drop(given_up_rows);
}

/// Whoever empties the buffer takes the rows of a write without an answer with it, so the emitter
/// keeps neither the write nor the columns it was made from, and the next rows go out on their own.
#[nervix_primitives::test]
async fn a_buffer_that_is_emptied_keeps_no_write_without_an_answer() {
    let mut fixture = Fixture::new(
        WritePlanning::default(),
        [
            PublishAnswer::Writes(vec![WriteAnswer::Unanswered]),
            PublishAnswer::ConfirmAll,
        ],
        drawing_projection(),
    );
    let _taken_rows = fixture.arrive(&[1, 2]);
    let failed = fixture
        .publish()
        .await
        .expect_err("nobody answered for the write");
    assert!(emitter_publish_error_is_retryable(&failed));

    let taken = fixture.buffer.drain_pending();

    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].resolved_rows(), [false, false]);
    drop(taken);
    assert!(fixture.buffer.publication_mut().row_writes.is_empty());
    assert_eq!(held_by_emitters(&fixture.context), 0);
    let completions = fixture.arrive(&[3]);
    fixture.publish().await.expect("the new row is confirmed");
    assert_eq!(
        fixture.selections(),
        vec![
            vec![vec![selected(0, &[0, 1])]],
            vec![vec![selected(0, &[0])]],
        ]
    );
    let keys = fixture.keys();
    assert_ne!(keys[0], keys[1]);
    for completion in completions {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
}

/// The columns a mapping computed exist nowhere but in the writes that carry their rows, so they
/// count in the node's line for emitters until the last of those writes is settled. A column the
/// mapping passes through is the buffered batch's own and counts once.
#[nervix_primitives::test]
async fn computed_columns_count_as_held_until_the_last_write_that_shares_them_is_settled() {
    let writes_of_one_row = || WritePlanning {
        rows: count(1),
        outstanding: count(2),
        foreign_row: false,
    };
    let script = || {
        [
            PublishAnswer::Writes(vec![WriteAnswer::Deliver, WriteAnswer::Unanswered]),
            PublishAnswer::ConfirmAll,
        ]
    };
    let mut passing = Fixture::new(
        writes_of_one_row(),
        script(),
        values_projection(
            ConnectorKind::Snowflake,
            &input_schema(),
            &[("value", "input.value")],
        ),
    );
    let _completions = passing.arrive(&[1, 2]);
    let buffered = held_by_emitters(&passing.context);
    let failed = passing
        .publish()
        .await
        .expect_err("nobody answered for the second write");
    assert!(emitter_publish_error_is_retryable(&failed));
    assert_eq!(
        held_by_emitters(&passing.context),
        buffered,
        "a column that is passed through adds nothing"
    );

    let mut computing = Fixture::new(
        writes_of_one_row(),
        script(),
        values_projection(
            ConnectorKind::Snowflake,
            &input_schema(),
            &[("value", "input.value"), ("doubled", "input.value * 2")],
        ),
    );
    let _completions = computing.arrive(&[1, 2]);
    let buffered = held_by_emitters(&computing.context);
    let failed = computing
        .publish()
        .await
        .expect_err("nobody answered for the second write");
    assert!(emitter_publish_error_is_retryable(&failed));
    let keeping = held_by_emitters(&computing.context);
    assert!(
        keeping > buffered,
        "the write without an answer keeps the column it shared with the confirmed one"
    );
    computing.publish().await.expect("the write is confirmed");
    assert_eq!(
        held_by_emitters(&computing.context),
        buffered,
        "a settled write keeps nothing"
    );
    computing.buffer.clear();
    assert_eq!(held_by_emitters(&computing.context), 0);
}

/// A plan that names a row nobody handed over is the connector's defect: nothing of it goes out,
/// and no retry repeats it.
#[nervix_primitives::test]
async fn a_plan_that_names_a_foreign_row_hands_nothing_over_and_is_not_retried() {
    let mut fixture = Fixture::new(
        WritePlanning {
            foreign_row: true,
            ..WritePlanning::default()
        },
        [],
        drawing_projection(),
    );
    let _completions = fixture.arrive(&[1, 2]);

    let error = fixture
        .publish()
        .await
        .expect_err("the plan names a row the run does not carry");

    assert_eq!(
        *error.current_context(),
        EmitterRuntimeError::RowPreparation {
            batch_index: 0,
            violation: RowPreparationViolation::Unselected { batch: 0, row: 2 },
        }
    );
    assert!(!emitter_publish_error_is_retryable(&error));
    assert!(fixture.selections().is_empty());
    assert_eq!(fixture.pending_rows(), [[0, 1]]);
}

/// The rows of two buffered batches as a run whose rows two writes carry.
struct TwoWrites {
    batches: Vec<EmitterPublishBatch>,
    store: RowWriteStore,
    columns: Vec<String>,
    _completions: Vec<AckCompletion>,
}

impl TwoWrites {
    /// The first write carries rows 0 and 1 of batch 0, the second row 2 of it and row 0 of batch 1.
    fn handed_over() -> Self {
        let mut batches = Vec::new();
        let mut completions = Vec::new();
        let mut run = Vec::new();
        for (batch_index, values) in [vec![1, 2, 3], vec![4]].into_iter().enumerate() {
            let (batch, batch_completions) = acknowledged_batch(&values, 10);
            run.push(RunCarrier {
                batch_index,
                carried: CarriedRows {
                    columns: Arc::new(MappedColumns {
                        batch: batch.relay_batch().batch.batch().clone(),
                        occurred_at: Timestamp::from_unix_nanos(10),
                        _held: HeldBatchLine::detached(HeldMemoryHolder::Emitters).hold_computed(
                            batch.relay_batch().batch.batch(),
                            batch.relay_batch().batch.batch(),
                        ),
                    }),
                    rows: (0..values.len()).collect(),
                },
            });
            batches.push(batch);
            completions.extend(batch_completions);
        }
        let mut store = RowWriteStore::default();
        for members in [
            vec![position(0, 0), position(0, 1)],
            vec![position(0, 2), position(1, 0)],
        ] {
            store
                .hand_over(PlannedRowWrite::of(members, &run), &mut batches)
                .assured("both writes carry pending rows of the buffered batches");
        }
        Self {
            batches,
            store,
            columns: vec!["value".to_string()],
            _completions: completions,
        }
    }

    fn settle(&mut self, outcome: RowWriteOutcome) -> EmitterRuntimeResult<SettledRowWrites> {
        let PreparedWrite { records, payloads } =
            self.store.attempt(NonZeroUsize::MAX, &self.columns);
        drop(records);
        self.store.settle(&mut self.batches, &payloads, outcome)
    }
}

/// An answer that names a write or a row it was not asked about, or one twice, is the connector's
/// defect. It settles nothing, not even the writes answered properly beside it, and no retry
/// repeats it.
#[nervix_primitives::test]
async fn an_answer_that_breaks_the_contract_settles_nothing_and_is_not_retried() {
    fn refused(rows: &[EmitterRecordPosition]) -> RowWriteAnswer {
        let mut refused = Vec::with_capacity(rows.len());
        for row in rows {
            refused.push(RejectedEmitterMember::external(
                *row,
                Timestamp::from_unix_nanos(10),
                "refused".to_string(),
                None,
            ));
        }
        RowWriteAnswer::RowsRefused(refused)
    }
    let refusal = |violation| EmitterRuntimeError::RowRefusal {
        write: 1,
        violation,
    };
    for (id, answer, expected) in [
        (1, refused(&[]), refusal(RowRefusalViolation::NoRow)),
        (
            1,
            refused(&[position(1, 0), position(0, 1)]),
            refusal(RowRefusalViolation::NotCarried { batch: 0, row: 1 }),
        ),
        (
            1,
            refused(&[position(1, 0), position(1, 0)]),
            refusal(RowRefusalViolation::NamedTwice { batch: 1, row: 0 }),
        ),
        (
            0,
            RowWriteAnswer::NotWritten,
            EmitterRuntimeError::EmitterRecordAnsweredTwice { record: 0 },
        ),
        (
            2,
            RowWriteAnswer::Delivered,
            EmitterRuntimeError::UnknownEmitterRecord {
                record: 2,
                records: 2,
            },
        ),
    ] {
        let mut writes = TwoWrites::handed_over();
        let mut outcome = RowWriteOutcome::with_capacity(2);
        outcome.answer(EmitterRecordId::new(0), RowWriteAnswer::Delivered);
        outcome.answer(EmitterRecordId::new(id), answer);

        let Err(error) = writes.settle(outcome) else {
            panic!("the answers break the contract as {expected:?}")
        };

        assert_eq!(*error.current_context(), expected);
        assert!(!emitter_publish_error_is_retryable(&error));
        let kept = writes.store.attempt(NonZeroUsize::MAX, &writes.columns);
        assert_eq!(kept.records.len(), 2, "both writes stay as they were");
        for batch in &writes.batches {
            assert!(batch.pending_record_rows().is_empty());
            assert!(!batch.resolved_rows().contains(&true));
        }
    }
}

/// A connector that reports no failure and yet leaves a write without an answer has the attempt
/// retried, with that write kept and the answered one settled.
#[nervix_primitives::test]
async fn a_write_left_out_of_the_answers_is_kept_and_retried() {
    let mut writes = TwoWrites::handed_over();
    let mut outcome = RowWriteOutcome::with_capacity(1);
    outcome.answer(EmitterRecordId::new(1), RowWriteAnswer::Delivered);

    let settled = writes
        .settle(outcome)
        .expect("the one answer names a write of the attempt");

    let unresolved = settled
        .unresolved
        .expect("the first write has no answer, which the host retries");
    assert_eq!(
        *unresolved.current_context(),
        EmitterRuntimeError::UnansweredEmitterRecords {
            unanswered: 1,
            records: 2,
        }
    );
    assert!(emitter_publish_error_is_retryable(&unresolved));
    assert_eq!(settled.answered_rows, 2);
    assert_eq!(writes.batches[0].resolved_rows(), [false, false, true]);
    assert_eq!(writes.batches[1].resolved_rows(), [true]);
    let kept = writes.store.attempt(NonZeroUsize::MAX, &writes.columns);
    assert_eq!(kept.records.len(), 1);
}

/// The fault a scenario injects cuts the answers after the first ones, as an emitter does that
/// stalls between two of its writes.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn an_injected_stall_leaves_the_later_writes_without_an_answer() {
    let mut fixture = Fixture::new(
        WritePlanning {
            rows: count(1),
            outstanding: count(3),
            foreign_row: false,
        },
        [PublishAnswer::ConfirmAll, PublishAnswer::ConfirmAll],
        drawing_projection(),
    );
    fixture
        .context
        .runtime
        .inner
        .fault_injection
        .stall_emitter_connector_after_resolving("output", 1);
    let completions = fixture.arrive(&[1, 2, 3]);

    let stalled = fixture
        .publish()
        .await
        .expect_err("the emitter stalls after its first write");
    assert!(emitter_publish_error_is_retryable(&stalled));
    assert_eq!(
        emitter_error_message(&stalled),
        "fault injector stalled the emitter after it resolved 1 records"
    );
    assert_eq!(fixture.resolved_rows(), [[true, false, false]]);

    fixture.publish().await.expect("the stall cut one attempt");

    let keys = fixture.keys();
    assert_eq!(keys[0][1..], keys[1][..]);
    fixture.assert_counted_unanswered(2);
    for completion in completions {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
}

/// What becomes of one write the model table is handed.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum WriteEvent {
    /// The write reaches the table, and the answer comes back.
    Answered,
    /// The request is lost before the table sees it.
    RequestLost,
    /// The table takes or refuses the write, and its answer is lost.
    AnswerLost,
    /// The emitter knows that it did not make the write.
    NotWritten,
}

/// One source batch of a generated case.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct GeneratedBatch {
    /// Whether the table refuses each row.
    #[generator(bolero::generator::produce_with::<Vec<bool>>().len(1_usize..=6))]
    refused: Vec<bool>,
    /// Whether the rows come from the second source relay.
    second_relay: bool,
    /// Whether a failed attempt precedes this batch's arrival.
    arrives_later: bool,
}

#[derive(Debug, Clone, bolero::TypeGenerator)]
struct GeneratedCase {
    #[generator(bolero::generator::produce_with::<Vec<GeneratedBatch>>().len(1_usize..=5))]
    batches: Vec<GeneratedBatch>,
    rows: u8,
    outstanding: u8,
    /// Whether the table's refusals name the rows they are about.
    names_rows: bool,
    /// What becomes of the writes, in the order they are handed over. Every later one is answered.
    #[generator(bolero::generator::produce_with::<Vec<WriteEvent>>().len(0_usize..=16))]
    events: Vec<WriteEvent>,
    gives_up_after: u8,
}

impl GeneratedCase {
    /// After how many failed attempts the host gives up the oldest batch it buffers, if it does.
    fn gives_up_after(&self) -> Option<usize> {
        match self.gives_up_after % 4 {
            0 => None,
            failures => Some(usize::from(failures)),
        }
    }
}

/// The value of row `row` of a generated case, which tells the model whether the table refuses it.
fn model_value(row: usize, refused: bool) -> i64 {
    let row = i64::try_from(row).assured("a generated case has a few rows");
    row * 2 + i64::from(refused)
}

fn refused_by_the_table(row: &WrittenRow) -> bool {
    row.value % 2 == 1
}

/// What the model recorded about one key.
struct KnownWrite {
    content: Vec<WrittenRow>,
    /// Whether the table took the write.
    applied: bool,
    /// Whether the emitter told the host what became of it.
    answered: bool,
}

/// What a table that recognizes a repeated key saw, beside the rows it holds.
#[derive(Default)]
struct ModelTable {
    known: BTreeMap<EmitterRowWriteKey, KnownWrite>,
    /// How often each source value was written.
    rows: BTreeMap<i64, u32>,
    events: VecDeque<WriteEvent>,
    names_rows: bool,
}

impl ModelTable {
    /// Takes one write as the emitter hands it over, and answers for it unless the connection
    /// loses the request or the answer.
    fn receive(&mut self, write: &EmitterRowWrite<'_>) -> Option<RowWriteAnswer> {
        let mut content = Vec::new();
        for carrier in &write.rows.carriers {
            content.extend(written_rows(carrier.batch, carrier.selected_rows));
        }
        let event = self.events.pop_front().unwrap_or(WriteEvent::Answered);
        let known = self.known.entry(write.key).or_insert_with(|| KnownWrite {
            content: content.clone(),
            applied: false,
            answered: false,
        });
        assert_eq!(
            known.content, content,
            "a key always comes with the content it first came with"
        );
        assert!(
            !known.answered,
            "a write that was answered for never returns"
        );
        match event {
            WriteEvent::RequestLost => return None,
            WriteEvent::NotWritten if known.applied => return None,
            WriteEvent::NotWritten => {
                known.answered = true;
                return Some(RowWriteAnswer::NotWritten);
            }
            WriteEvent::Answered | WriteEvent::AnswerLost => {}
        }
        let refused = content.iter().any(refused_by_the_table);
        if !refused && !known.applied {
            known.applied = true;
            for row in &content {
                let written = self.rows.entry(row.value).or_default();
                *written = written
                    .checked_add(1)
                    .assured("a generated case makes a few writes");
            }
        }
        if matches!(event, WriteEvent::AnswerLost) {
            return None;
        }
        known.answered = true;
        if !refused {
            return Some(RowWriteAnswer::Delivered);
        }
        if !self.names_rows {
            return Some(write.refused("refused write".to_string(), None));
        }
        let mut rows = Vec::new();
        for (member, row) in write.rows.members().into_iter().zip(&content) {
            if refused_by_the_table(row) {
                rows.push(RejectedEmitterMember::external(
                    write.rows.position(member),
                    write.rows.occurred_at(member),
                    "refused row".to_string(),
                    None,
                ));
            }
        }
        Some(RowWriteAnswer::RowsRefused(rows))
    }
}

/// An emitter that plans writes of a fixed number of rows and makes them against the model table.
struct ModelEmitter {
    table: Arc<Mutex<ModelTable>>,
    rows: NonZeroUsize,
    outstanding: NonZeroUsize,
}

#[async_trait]
impl EmitterLifecycle for ModelEmitter {
    fn kind(&self) -> EmitterEntityKind {
        EmitterEntityKind::Snowflake(nervix_models::SnowflakeEmitterEntity::Table)
    }

    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RowWriteEmitter for ModelEmitter {
    fn outstanding_writes(&self) -> NonZeroUsize {
        self.outstanding
    }

    async fn prepare(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> EmitterWriteResult<RowWritePreparation> {
        let mut prepared = RowWritePreparation::default();
        for write in rows.members().chunks(self.rows.get()) {
            prepared.writes.push(PreparedRowWrite {
                members: write.iter().map(|member| rows.position(*member)).collect(),
            });
        }
        Ok(prepared)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the property reads the model table after each attempt",
            key = "one model table",
            bound = "the writes of one call against an in-memory model; the guard ends before any \
                     await"
        )
    )]
    async fn publish(&mut self, writes: Vec<EmitterRowWrite<'_>>) -> RowWriteOutcome {
        assert!(!writes.is_empty(), "the host hands over at least one write");
        assert!(writes.len() <= self.outstanding.get());
        let mut table = self.table.lock();
        let uncertain = writes
            .iter()
            .filter(|write| table.known.contains_key(&write.key))
            .count();
        assert!(
            uncertain == 0 || uncertain == writes.len(),
            "no new write is made beside one whose outcome nobody knows"
        );
        let mut outcome = RowWriteOutcome::with_capacity(writes.len());
        let mut failed = false;
        for write in &writes {
            match table.receive(write) {
                Some(answer) => {
                    failed |= matches!(answer, RowWriteAnswer::NotWritten);
                    outcome.answer(write.id, answer);
                }
                None => failed = true,
            }
        }
        if failed {
            outcome.fail(Report::new(EmitterWriteError::Publish {
                connector: "model",
            }));
        }
        outcome
    }
}

/// One source row of a generated case, with the outcome its source waits for.
struct ModelRow {
    value: i64,
    refused: bool,
    completion: AckCompletion,
}

/// A generated case as it runs: the buffer under test, the batches that have not arrived yet and
/// the rows of those that have.
struct ModelRun {
    buffer: EmitterBatchBuffer,
    connector: MappedRowWriteEmitter,
    table: Arc<Mutex<ModelTable>>,
    arriving: VecDeque<EmitterPublishBatch>,
    rows: Vec<ModelRow>,
    /// The rows of the batches the host gave up, whose writes may have been made.
    given_up: BTreeSet<i64>,
}

impl ModelRun {
    fn new(case: &GeneratedCase, context: &EmitterConnectorContext) -> Self {
        let table = Arc::new(Mutex::new(ModelTable {
            events: case.events.iter().copied().collect(),
            names_rows: case.names_rows,
            ..ModelTable::default()
        }));
        let mut buffer = empty_buffer(context);
        let mut arriving = VecDeque::new();
        let mut rows = Vec::new();
        for generated in &case.batches {
            let mut values = Vec::with_capacity(generated.refused.len());
            for refused in &generated.refused {
                values.push(model_value(
                    rows.len()
                        .checked_add(values.len())
                        .assured("a generated case has a few rows"),
                    *refused,
                ));
            }
            let relay = match generated.second_relay {
                true => "second",
                false => "first",
            };
            let (batch, completions) = acknowledged_batch_from(relay, &values, 10);
            for ((value, refused), completion) in
                values.into_iter().zip(&generated.refused).zip(completions)
            {
                rows.push(ModelRow {
                    value,
                    refused: *refused,
                    completion,
                });
            }
            if generated.arrives_later || !arriving.is_empty() {
                arriving.push_back(batch);
            } else {
                Self::retain(&mut buffer, batch);
            }
        }
        let connector = MappedRowWriteEmitter::new(
            Box::new(ModelEmitter {
                table: table.clone(),
                rows: count(usize::from(case.rows % 4) + 1),
                outstanding: count(usize::from(case.outstanding % 3) + 1),
            }),
            drawing_projection(),
        );
        Self {
            buffer,
            connector,
            table,
            arriving,
            rows,
            given_up: BTreeSet::new(),
        }
    }

    fn retain(buffer: &mut EmitterBatchBuffer, batch: EmitterPublishBatch) {
        buffer
            .retain_without_cadence(batch)
            .assured("the fixture buffer has an initialized immediate flush policy");
    }

    /// Publishes until nothing is buffered and nothing is still to arrive. Each failed attempt
    /// used up an event of the case, so the attempts are bounded by them.
    async fn run(&mut self, case: &GeneratedCase, context: &EmitterConnectorContext) {
        let mut attempts = 0_usize;
        let mut failures = 0_usize;
        while !self.buffer.is_empty() || !self.arriving.is_empty() {
            nervix_primitives::task::consume_budget().await;
            attempts = attempts
                .checked_add(1)
                .assured("the attempts of one case are bounded");
            assert!(
                attempts <= case.events.len() + case.batches.len() + 1,
                "every attempt settles its rows or uses up an event"
            );
            let published = self
                .connector
                .publish_batches(context, self.buffer.publication_mut())
                .await;
            match published {
                Ok(()) => {
                    assert!(
                        self.buffer
                            .pending()
                            .iter()
                            .all(|batch| !batch.resolved_rows().contains(&false)),
                        "an attempt without a failure settles every row"
                    );
                    assert!(self.buffer.publication_mut().row_writes.is_empty());
                    self.buffer.clear();
                }
                Err(error) => {
                    assert!(emitter_publish_error_is_retryable(&error), "{error:?}");
                    failures = failures
                        .checked_add(1)
                        .assured("the attempts of one case are bounded");
                    if case.gives_up_after() == Some(failures) {
                        self.give_up_oldest().await;
                    }
                }
            }
            if let Some(batch) = self.arriving.pop_front() {
                Self::retain(&mut self.buffer, batch);
            }
        }
        assert_eq!(held_by_emitters(context), 0, "nothing is held at the end");
    }

    /// The host gives up the oldest buffered batch, with every batch its writes share rows with.
    async fn give_up_oldest(&mut self) {
        let Some(oldest) = self.buffer.publication_mut().batches.first_mut() else {
            return;
        };
        oldest.give_up_now();
        for batch in self.buffer.take_given_up(GiveUpClock::now()).await {
            let mapped = batch.relay_batch().batch.batch();
            let values = mapped
                .column_by_name("value")
                .assured("the input schema has one field")
                .as_primitive::<arrow_array::types::Int64Type>();
            self.given_up.extend(values.values().iter().copied());
            batch.fail_owed("given up");
        }
    }

    /// Compares what the table holds, and what each source was told, with what the case allows.
    async fn check(self) {
        let written = std::mem::take(&mut self.table.lock().rows);
        for ModelRow {
            value,
            refused,
            completion,
        } in self.rows
        {
            nervix_primitives::task::consume_budget().await;
            let times = written.get(&value).copied().unwrap_or_default();
            let outcome = completion.wait().await;
            if refused {
                assert_eq!(times, 0, "the table takes no write with a refused row");
                assert!(matches!(outcome, AckOutcome::NoAck(_)));
            } else if outcome == AckOutcome::Ack {
                assert_eq!(times, 1, "a confirmed row is in the table once");
            } else {
                assert!(
                    self.given_up.contains(&value),
                    "only a given-up row fails without being refused"
                );
                assert!(times <= 1, "a row is never written twice");
            }
        }
    }
}

/// Against a table that recognizes a repeated key, no connection failure loses or repeats a row:
/// a key always comes with the rows and values it first came with, no new write is made beside one
/// whose outcome is unknown, every row the table can take is in it exactly once when its source is
/// told so, and every row it refuses is rejected alone. A row the host gives up may have been
/// written once.
#[test]
fn bolero_row_writes_reach_a_table_that_recognizes_their_keys_exactly_once() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .with_type::<GeneratedCase>()
        .for_each(|case| {
            let case = case.clone();
            on_a_node_worker_stack(async move {
                let context = emitter_context();
                let mut run = ModelRun::new(&case, &context);
                run.run(&case, &context).await;
                run.check().await;
            });
        });
}
