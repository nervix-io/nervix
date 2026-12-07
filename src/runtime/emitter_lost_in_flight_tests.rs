//! The host's settlement of records a broken transfer had written, through the answers of one write.
//!
//! Layer: test harness.
//! - **Owns.** Owner tests of each `ON LOST IN FLIGHT` action over written and unwritten records,
//!   for a record emitter's retained payloads and a row emitter's rows.
//! - **Depends on.** The production answer check, payload retention, row settlement and the emitter
//!   interaction metrics.
//! - **Must not know.** Any connector, the registry or the grammar.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use nervix_connector::{EmitterRecord, EmitterRecordId, EmitterWriteError, PerRecordOutcome};
use nervix_models::LostInFlightAction;

use super::{
    super::{
        emitter_envelope::BatchEnvelope,
        emitter_record_writes::{EncodedPayload, PreparedPayloads},
        internal_batch_payloads::{PreparedPayload, PreparedWrite},
    },
    *,
};
use crate::{
    metrics::EmitterWork,
    runtime::test_fixtures::{emitter_context, input_schema},
};

/// One buffered batch whose rows each carry an acknowledgement root of their own, and the
/// completions of those roots in row order.
fn batch(values: &[i64], execution_now: i64) -> (EmitterPublishBatch, Vec<AckCompletion>) {
    let mut messages = Vec::with_capacity(values.len());
    let mut completions = Vec::with_capacity(values.len());
    for value in values {
        let (acks, completion) = AckSet::root();
        messages.push(RelayMessage {
            key: None,
            record: test_runtime_row([("value".to_string(), RuntimeValue::I64(*value))]),
            acks,
        });
        completions.push(completion);
    }
    let batch = RelayRecordBatch::from_messages(input_schema(), messages)
        .expect("the test rows match the emitter input schema");
    (
        EmitterPublishBatch::from_batch(batch, Timestamp::from_unix_nanos(execution_now)),
        completions,
    )
}

fn position(batch_index: usize, row_index: usize) -> EmitterRecordPosition {
    EmitterRecordPosition {
        batch_index,
        row_index,
    }
}

fn payload(members: &[EmitterRecordPosition], bytes: &str) -> PreparedPayload<EncodedPayload> {
    PreparedPayload {
        members: members.to_vec(),
        occurred_at: Timestamp::from_unix_nanos(1),
        content: EncodedPayload {
            envelope: BatchEnvelope {
                destination: None,
                headers: EmitterHeaders::Text(Vec::new()),
                message_group: None,
                clauses: None,
            },
            payload: bytes.as_bytes().to_vec(),
        },
    }
}

fn written(write: &PreparedWrite<EmitterRecord, EmitterWork>) -> Vec<Vec<u8>> {
    let mut payloads = Vec::with_capacity(write.records.len());
    for record in &write.records {
        payloads.push(record.payload.clone());
    }
    payloads
}

/// Three payloads in one write: the first carries two rows of the first batch, the second one row
/// of the second batch, and the third one more row of the second batch.
struct Write {
    batches: Vec<EmitterPublishBatch>,
    first: Vec<AckCompletion>,
    second: Vec<AckCompletion>,
    prepared: PreparedPayloads<EncodedPayload>,
}

impl Write {
    fn new() -> Self {
        let (first_batch, first) = batch(&[1, 2], 10);
        let (second_batch, second) = batch(&[3, 4], 20);
        let mut batches = vec![first_batch, second_batch];
        let mut prepared = PreparedPayloads::default();
        for (members, bytes) in [
            (vec![position(0, 0), position(0, 1)], "[1,2]"),
            (vec![position(1, 0)], "[3]"),
            (vec![position(1, 1)], "[4]"),
        ] {
            prepared
                .retain(payload(&members, bytes), &mut batches)
                .expect("every member is a pending row of a buffered batch");
        }
        Self {
            batches,
            first,
            second,
            prepared,
        }
    }

    /// The outcome of a transfer that broke while writing the second payload: the first two were
    /// at least partly written, and the third never was.
    fn broken() -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(0);
        outcome.fail_in_flight(
            Report::new(EmitterWriteError::Publish { connector: "test" }),
            [EmitterRecordId::new(0), EmitterRecordId::new(1)],
        );
        outcome
    }
}

fn describe_line<'a>(lines: &'a [String], prefix: &str) -> &'a str {
    let Some(line) = lines.iter().find(|line| line.starts_with(prefix)) else {
        panic!("DESCRIBE shows no line starting with {prefix}: {lines:?}");
    };
    line
}

/// Asserts the count of `action` and the latest occurrence `DESCRIBE` shows.
fn assert_observed(context: &EmitterConnectorContext, action: LostInFlightAction, messages: u64) {
    let lines = context.interactions.describe_lines();
    for counted in LostInFlightAction::ALL {
        let expected = if counted == action { messages } else { 0 };
        let label = format!("action=\"{}\"", counted.label());
        let Some(line) = lines.iter().find(|line| {
            line.starts_with("nervix_emitter_records_lost_in_flight_total{")
                && line.contains(&label)
        }) else {
            panic!("DESCRIBE shows no count with {label}: {lines:?}");
        };
        assert!(line.ends_with(&format!(" total={expected}")), "{line}");
    }
    let last = describe_line(&lines, "lost_in_flight_last{");
    assert!(
        last.contains(&format!(
            "action={} messages={messages} at=",
            action.label()
        )),
        "{last}"
    );
}

#[nervix_primitives::test]
async fn resend_keeps_every_written_payload_retained_for_the_retry() {
    let context = emitter_context();
    let mut write = Write::new();
    let attempt = write.prepared.next_write();

    let answers = write
        .prepared
        .answers(
            &mut write.batches,
            attempt.payloads,
            Write::broken(),
            Some(LostInFlightAction::Resend),
        )
        .expect("the answers name records of this write");
    let failure = answers
        .apply(
            &context,
            &mut write.batches,
            DeliveredAcknowledgements::Host,
        )
        .await
        .expect_err("the broken transfer fails the attempt");

    assert!(emitter_publish_error_is_retryable(&failure));
    assert_eq!(
        written(&write.prepared.next_write()),
        vec![b"[1,2]".to_vec(), b"[3]".to_vec(), b"[4]".to_vec()],
        "the retry writes the written payloads again, then the one never written"
    );
    assert!(
        write
            .batches
            .iter()
            .all(|batch| batch.resolved_rows() == vec![false, false])
    );
    assert_observed(&context, LostInFlightAction::Resend, 3);
}

#[nervix_primitives::test]
async fn assume_delivered_delivers_every_written_row_and_retries_only_the_unwritten() {
    let context = emitter_context();
    let mut write = Write::new();
    let attempt = write.prepared.next_write();

    let answers = write
        .prepared
        .answers(
            &mut write.batches,
            attempt.payloads,
            Write::broken(),
            Some(LostInFlightAction::AssumeDelivered),
        )
        .expect("the answers name records of this write");
    // The written rows resolve as the payloads stop being retained, before anything is awaited.
    assert_eq!(write.batches[0].resolved_rows(), vec![true, true]);
    assert_eq!(write.batches[1].resolved_rows(), vec![true, false]);
    let failure = answers
        .apply(
            &context,
            &mut write.batches,
            DeliveredAcknowledgements::Host,
        )
        .await
        .expect_err("the unwritten record keeps the attempt failed");

    assert!(emitter_publish_error_is_retryable(&failure));
    assert_eq!(
        written(&write.prepared.next_write()),
        vec![b"[4]".to_vec()],
        "only the record the transfer never wrote is written again"
    );
    // The second batch's second row was never written, so nothing acknowledges it yet.
    let _unwritten = write.second.split_off(1);
    for completion in write.first.into_iter().chain(write.second) {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
    assert_observed(&context, LostInFlightAction::AssumeDelivered, 3);
}

#[nervix_primitives::test]
async fn fail_gives_every_written_row_an_error_and_retries_only_the_unwritten() {
    let context = emitter_context();
    let mut write = Write::new();
    let attempt = write.prepared.next_write();

    let answers = write
        .prepared
        .answers(
            &mut write.batches,
            attempt.payloads,
            Write::broken(),
            Some(LostInFlightAction::Fail),
        )
        .expect("the answers name records of this write");
    // The written rows wait for their message errors as pending rows, carried by no payload.
    assert_eq!(write.batches[0].pending_record_rows(), vec![0, 1]);
    assert_eq!(write.batches[1].pending_record_rows(), vec![0]);
    let failure = answers
        .apply(
            &context,
            &mut write.batches,
            DeliveredAcknowledgements::Host,
        )
        .await
        .expect_err("the unwritten record keeps the attempt failed");

    assert!(emitter_publish_error_is_retryable(&failure));
    assert_eq!(written(&write.prepared.next_write()), vec![b"[4]".to_vec()]);
    assert_eq!(write.batches[0].resolved_rows(), vec![true, true]);
    assert_eq!(write.batches[1].resolved_rows(), vec![true, false]);
    // The second batch's second row was never written, so nothing resolves it yet.
    let _unwritten = write.second.split_off(1);
    for completion in write.first.into_iter().chain(write.second) {
        let AckOutcome::NoAck(message) = completion.wait().await else {
            panic!("a failed row is not acknowledged");
        };
        assert!(message.contains("unknown"), "{message}");
    }
    let lines = context.interactions.describe_lines();
    let failed = describe_line(&lines, "nervix_emitter_records_failed_total{");
    assert!(failed.ends_with(" total=3"), "{failed}");
    assert_observed(&context, LostInFlightAction::Fail, 3);
}

#[test]
fn a_record_lost_in_flight_where_none_is_declared_breaks_the_contract() {
    let mut write = Write::new();
    let attempt = write.prepared.next_write();

    let error = write
        .prepared
        .answers(&mut write.batches, attempt.payloads, Write::broken(), None)
        .expect_err("the emitter declares no ON LOST IN FLIGHT");

    assert_eq!(
        *error.current_context(),
        EmitterRuntimeError::UndeclaredLostInFlight { records: 2 }
    );
    assert!(!emitter_publish_error_is_retryable(&error));
}

#[test]
fn a_record_lost_in_flight_is_checked_like_every_other_answer() {
    for (lost, delivered, expected) in [
        (
            3,
            None,
            EmitterRuntimeError::UnknownEmitterRecord {
                record: 3,
                records: 3,
            },
        ),
        (
            1,
            Some(1),
            EmitterRuntimeError::EmitterRecordAnsweredTwice { record: 1 },
        ),
    ] {
        let mut write = Write::new();
        let attempt = write.prepared.next_write();
        let mut outcome = PerRecordOutcome::with_capacity(1);
        if let Some(record) = delivered {
            outcome.deliver(EmitterRecordId::new(record));
        }
        outcome.fail_in_flight(
            Report::new(EmitterWriteError::Publish { connector: "test" }),
            [EmitterRecordId::new(lost)],
        );

        let error = write
            .prepared
            .answers(
                &mut write.batches,
                attempt.payloads,
                outcome,
                Some(LostInFlightAction::Resend),
            )
            .expect_err("the answer breaks the contract");

        assert_eq!(*error.current_context(), expected);
    }
}

/// A row emitter names its rows directly: the action settles exactly the rows it names, and every
/// other row the write carried stays pending for the retry.
#[nervix_primitives::test]
async fn a_row_emitter_settles_the_rows_it_names_by_the_declared_action() {
    for action in LostInFlightAction::ALL {
        let context = emitter_context();
        let (only, completions) = batch(&[1, 2, 3], 10);
        let mut batches = vec![only];
        let mut outcome = PerRecordOutcome::with_capacity(0);
        outcome.fail_in_flight(
            Report::new(EmitterWriteError::Publish { connector: "test" }),
            [position(0, 0), position(0, 1)],
        );

        let answers =
            RowAnswers::of_rows(outcome, Some(action)).expect("the emitter declares the action");
        let failure = answers
            .apply(&context, &mut batches, DeliveredAcknowledgements::Host)
            .await
            .expect_err("the broken transfer fails the attempt");

        assert!(emitter_publish_error_is_retryable(&failure));
        let expected = match action {
            LostInFlightAction::Resend => vec![false, false, false],
            LostInFlightAction::AssumeDelivered | LostInFlightAction::Fail => {
                vec![true, true, false]
            }
        };
        assert_eq!(batches[0].resolved_rows(), expected, "{}", action.label());
        assert_eq!(batches[0].pending_record_rows().last(), Some(&2));
        let mut completions = completions.into_iter();
        for completion in completions.by_ref().take(2) {
            match action {
                LostInFlightAction::Resend => drop(completion),
                LostInFlightAction::AssumeDelivered => {
                    assert_eq!(completion.wait().await, AckOutcome::Ack)
                }
                LostInFlightAction::Fail => {
                    let outcome = completion.wait().await;
                    assert!(matches!(outcome, AckOutcome::NoAck(_)), "{outcome:?}");
                }
            }
        }
        assert_observed(&context, action, 2);
    }

    let mut outcome = PerRecordOutcome::<EmitterRecordPosition>::with_capacity(0);
    outcome.fail_in_flight(
        Report::new(EmitterWriteError::Publish { connector: "test" }),
        [position(0, 0)],
    );
    let error = RowAnswers::of_rows(outcome, None).expect_err("no action is declared");
    assert_eq!(
        *error.current_context(),
        EmitterRuntimeError::UndeclaredLostInFlight { records: 1 }
    );
}
