use nervix_execution::{ExecutionConfig, MemoryBudgets, OperationLimits};
use nervix_models::{
    CodecJaqFormat, CodecJaqTransformations, CodecWireFormat, CreateCodec, CreateSchema,
    ParseAsType, ResolvedCodecWireFormat, SchemaField,
};
use ubyte::ByteUnit;

use super::*;
use crate::runtime_schema::{
    RuntimeRecordBatch, RuntimeSchemaError, RuntimeValue, compile_codec, compile_schema,
};

fn named<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str>,
    for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    N::try_from(raw).expect("valid name")
}

/// A codec of `format` over a one-field event schema whose ON INGESTION program is `program`.
fn unfolding_codec(format: CodecJaqFormat, program: &str) -> Arc<CompiledCodec> {
    let schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("event"),
        fields: vec![SchemaField {
            name: named("user_id"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    }));
    let transformations = CodecJaqTransformations {
        on_ingestion: Some(program.to_string()),
        on_emitting: None,
        on_emitting_batch: None,
    };
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("unfolding_codec"),
            wire_format: CodecWireFormat::JaqNative {
                format,
                transformations: transformations.clone(),
            },
            schema: named("event"),
            encoding_rules: Vec::new(),
        },
        schema,
        ResolvedCodecWireFormat::JaqNative {
            format,
            transformations: &transformations,
        },
    )
    .expect("the unfolding codec should compile")
}

/// What decoding one payload into a builder did.
struct Decoded {
    /// The messages appended, across every set.
    appended: usize,
    /// How many sets the payload took.
    sets: usize,
    /// The failure that ended the payload, after the messages appended before it.
    failed: Option<Report<CodecError>>,
}

/// Decodes `payload` into `builder` as an ingest group would, `room` messages per job.
async fn decode_with_room(
    codec: &Arc<CompiledCodec>,
    builder: &mut RuntimeRecordBatchBuilder,
    payload: &[u8],
    room: usize,
) -> Decoded {
    decode_on(&Executor::default(), codec, builder, payload, room).await
}

/// Decodes `payload` into `builder` on `executor`, `room` messages per job.
async fn decode_on(
    executor: &Executor,
    codec: &Arc<CompiledCodec>,
    builder: &mut RuntimeRecordBatchBuilder,
    payload: &[u8],
    room: usize,
) -> Decoded {
    let mut decoding = Some(
        PayloadDecoding::new(codec, payload.len(), PieceHistory::default())
            .expect("the codec transforms on ingestion"),
    );
    let mut decoded = Decoded {
        appended: 0,
        sets: 0,
        failed: None,
    };
    loop {
        let ChargedSet { mut set, charge } = PayloadDecoding::next_set(
            executor,
            &mut decoding,
            payload,
            SetLimit {
                messages: room,
                before_position: None,
            },
        )
        .await
        .unwrap_or_else(|stopped| panic!("the test executor runs every job: {stopped:?}"));
        decoded.sets += 1;
        if set.is_whole() {
            match set.append_whole_to(codec, builder) {
                Ok(appended) => decoded.appended += appended,
                Err(failed) => decoded.failed = Some(failed),
            }
        } else {
            let appended = set.append_to(codec, builder);
            decoded.appended += appended.messages;
            if let Some(failed) = appended.failed {
                decoded.failed = Some(failed);
            }
        }
        drop(charge);
        if decoded.failed.is_some() {
            return decoded;
        }
        match set.into_end() {
            SetEnd::More => continue,
            SetEnd::Ended => return decoded,
            SetEnd::Failed(failed) => {
                decoded.failed = Some(failed);
                return decoded;
            }
        }
    }
}

async fn decode(
    codec: &Arc<CompiledCodec>,
    builder: &mut RuntimeRecordBatchBuilder,
    payload: &[u8],
) -> Decoded {
    decode_with_room(codec, builder, payload, usize::MAX).await
}

fn user_ids(batch: &RuntimeRecordBatch) -> Vec<i64> {
    let mut user_ids = Vec::new();
    for row in 0..batch.batch().num_rows() {
        let value = batch
            .value(row, "user_id")
            .expect("the user id column must be readable");
        match value {
            Some(RuntimeValue::I64(user_id)) => user_ids.push(user_id),
            other => panic!("row {row} must hold an I64 user id, found {other:?}"),
        }
    }
    user_ids
}

#[nervix_primitives::test]
async fn unfolds_an_array_into_one_message_per_element_in_order() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".[]");
    let mut builder = codec.schema().batch_builder(3);

    let decoded = decode(
        &codec,
        &mut builder,
        br#"[{"user_id":1},{"user_id":2},{"user_id":3}]"#,
    )
    .await;

    assert!(decoded.failed.is_none());
    assert_eq!(decoded.appended, 3);
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        vec![1, 2, 3]
    );
}

#[nervix_primitives::test]
async fn unfolds_every_output_of_one_value_before_the_next_value() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "., {user_id: (.user_id * 10)}");
    let mut builder = codec.schema().batch_builder(4);

    let decoded = decode(&codec, &mut builder, b"{\"user_id\":1}\n{\"user_id\":2}\n").await;

    assert!(decoded.failed.is_none());
    assert_eq!(decoded.appended, 4);
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        vec![1, 10, 2, 20]
    );
}

#[nervix_primitives::test]
async fn decodes_a_payload_without_values_or_outputs_into_no_messages() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".[] | select(.keep)");
    let mut builder = codec.schema().batch_builder(1);

    assert_eq!(decode(&codec, &mut builder, b"").await.appended, 0);
    let selected_nothing = decode(&codec, &mut builder, br#"[{"user_id":1,"keep":false}]"#).await;
    assert!(selected_nothing.failed.is_none());
    assert_eq!(selected_nothing.appended, 0);
    assert_eq!(builder.rows(), 0);
}

#[nervix_primitives::test]
async fn a_message_that_does_not_fit_the_schema_keeps_the_messages_before_it() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".[]");
    let mut builder = codec.schema().batch_builder(4);

    let decoded = decode(
        &codec,
        &mut builder,
        br#"[{"user_id":1},{"user_id":"confidential"},{"user_id":3}]"#,
    )
    .await;

    let error = decoded
        .failed
        .expect("a message that does not fit the schema fails the payload");
    let CodecError::Unfold { position, cause } = error.current_context() else {
        panic!("the rejection must place its cause in the payload: {error:?}");
    };
    assert_eq!(
        *position,
        UnfoldPosition::Output {
            input: 0,
            output: 1
        }
    );
    assert!(
        matches!(
            cause.current_context(),
            CodecError::ParseField { field, .. } if field == "user_id"
        ),
        "{cause:?}"
    );
    assert!(
        matches!(
            cause.downcast_ref::<RuntimeSchemaError>(),
            Some(RuntimeSchemaError::JsonValueTypeMismatch { .. })
        ),
        "the Arrow builder's refusal must stay beneath the field failure: {cause:?}"
    );
    let message = format!("{error:#}");
    assert!(
        message.contains("codec 'unfolding_codec' failed to parse field 'user_id'"),
        "{message}"
    );
    assert!(message.ends_with("(input value 0, output 1)"), "{message}");
    assert!(!message.contains("confidential"), "{message}");
    // The message before the failure stays, and nothing after it is appended.
    assert_eq!(decoded.appended, 1);
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        vec![1]
    );
}

#[nervix_primitives::test]
async fn names_the_position_of_an_output_that_is_not_an_object() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".[]");
    let mut builder = codec.schema().batch_builder(2);

    let decoded = decode(&codec, &mut builder, br#"[{"user_id":1},7]"#).await;

    let error = decoded
        .failed
        .expect("an output that is not an object fails");
    assert_eq!(
        format!("{error:#}"),
        "codec 'unfolding_codec' expected an object (input value 0, output 1)"
    );
    assert_eq!(builder.rows(), 1);
}

#[nervix_primitives::test]
async fn names_the_position_of_an_output_that_has_no_json_form() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "{user_id: nan}");
    let mut builder = codec.schema().batch_builder(1);

    let decoded = decode(&codec, &mut builder, br#"{"user_id":1}"#).await;

    let error = decoded.failed.expect("NaN is outside JSON");
    let CodecError::Unfold { position, cause } = error.current_context() else {
        panic!("the rejection must place its cause in the payload: {error:?}");
    };
    assert_eq!(
        *position,
        UnfoldPosition::Output {
            input: 0,
            output: 0
        }
    );
    assert!(
        matches!(cause.current_context(), CodecError::JaqTransform { .. }),
        "{cause:?}"
    );
    assert_eq!(builder.rows(), 0);
}

#[nervix_primitives::test]
async fn a_malformed_value_ends_the_payload_there_and_keeps_the_values_before_it() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".");
    let mut builder = codec.schema().batch_builder(2);

    let decoded = decode(
        &codec,
        &mut builder,
        b"{\"user_id\":1}\n{\"user_id\":\n{\"user_id\":3}",
    )
    .await;

    let error = decoded
        .failed
        .expect("a truncated second value fails the payload");
    assert!(
        matches!(
            error.current_context(),
            CodecError::Unfold {
                position: UnfoldPosition::Input { input: 1 },
                ..
            }
        ),
        "{error:#}"
    );
    assert_eq!(decoded.appended, 1);
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        vec![1]
    );
}

#[nervix_primitives::test]
async fn names_the_format_and_the_reader_failure_of_a_malformed_input_value_once() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".");
    let mut builder = codec.schema().batch_builder(1);

    let decoded = decode(&codec, &mut builder, br#"{"user_id": secret}"#).await;

    let error = decoded.failed.expect("a value that is not JSON fails");
    assert_eq!(
        format!("{error:#}"),
        "failed to parse payload for codec 'unfolding_codec': failed to decode JSON payload: byte \
         offset 12: value expected (input value 0)"
    );
    assert_eq!(builder.rows(), 0);
}

#[nervix_primitives::test]
async fn a_whole_yaml_payload_is_kept_all_or_none_and_names_a_scalar_without_quoting_it() {
    let codec = unfolding_codec(CodecJaqFormat::Yaml, ".");
    let mut builder = codec.schema().batch_builder(1);

    let decoded = decode(
        &codec,
        &mut builder,
        b"user_id: 1\n---\nuser_id: !!int secret\n",
    )
    .await;

    let error = decoded.failed.expect("a scalar its tag cannot type fails");
    assert_eq!(
        format!("{error:#}"),
        "failed to parse payload for codec 'unfolding_codec': failed to decode YAML payload: \
         scalar at 3:15 is incompatible with tag int (input value 1)"
    );
    // YAML needs the whole text: its first document is not kept without the second.
    assert_eq!(decoded.appended, 0);
    assert_eq!(builder.rows(), 0);
}

#[nervix_primitives::test]
async fn reports_a_program_evaluation_error_without_the_values_it_failed_on() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "{user_id: (.user_id + 1)}");
    let mut builder = codec.schema().batch_builder(2);

    let decoded = decode(
        &codec,
        &mut builder,
        b"{\"user_id\":1}\n{\"user_id\":\"confidential\"}",
    )
    .await;

    let error = decoded.failed.expect("adding a number to a string fails");
    let message = format!("{error:#}");
    assert_eq!(
        message,
        "codec 'unfolding_codec' ON INGESTION program evaluation failed (input value 1)"
    );
    assert!(!message.contains("confidential"), "{message}");
    assert_eq!(decoded.appended, 1);
}

#[nervix_primitives::test]
async fn a_payload_takes_one_job_per_room_of_messages_at_value_boundaries() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "., {user_id: (.user_id * 10)}");
    let executor = Executor::default();
    let payload: &[u8] = b"{\"user_id\":1}\n{\"user_id\":2}\n{\"user_id\":3}\n{\"user_id\":4}\n";
    let mut decoding = Some(
        PayloadDecoding::new(&codec, payload.len(), PieceHistory::default())
            .expect("the codec transforms on ingestion"),
    );
    let limit = SetLimit {
        messages: 3,
        before_position: None,
    };
    let mut builder = codec.schema().batch_builder(8);

    // Two outputs per value and room for three messages: the first job, whose piece is the whole
    // payload, ends at the first value boundary past its room, so it holds two values, four
    // messages. Later pieces take the bytes their room of messages took, so a job may also end
    // with its piece, but always at a value boundary.
    let mut sets = Vec::new();
    loop {
        let ChargedSet { mut set, charge } =
            PayloadDecoding::next_set(&executor, &mut decoding, payload, limit)
                .await
                .expect("the job runs");
        sets.push(set.len());
        let appended = set.append_to(&codec, &mut builder);
        assert!(appended.failed.is_none());
        drop(charge);
        match set.into_end() {
            SetEnd::More => {}
            SetEnd::Ended => break,
            SetEnd::Failed(failed) => panic!("the payload is well formed: {failed:?}"),
        }
    }

    assert_eq!(sets.first(), Some(&4));
    assert_eq!(sets.iter().sum::<usize>(), 8);
    for messages in &sets {
        assert_eq!(messages % 2, 0, "a set holds whole values: {sets:?}");
        assert!(
            *messages <= 4,
            "a set ends at the first boundary past its room: {sets:?}"
        );
    }
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        vec![1, 10, 2, 20, 3, 30, 4, 40]
    );
}

#[nervix_primitives::test]
async fn a_job_ends_before_the_value_its_caller_holds_at() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".");
    let executor = Executor::default();
    let payload: &[u8] = b"{\"user_id\":1}\n{\"user_id\":2}\n{\"user_id\":3}\n";
    let mut decoding = Some(
        PayloadDecoding::new(&codec, payload.len(), PieceHistory::default())
            .expect("the codec transforms on ingestion"),
    );
    let limit = SetLimit {
        messages: usize::MAX,
        before_position: Some(2),
    };

    let first = PayloadDecoding::next_set(&executor, &mut decoding, payload, limit)
        .await
        .expect("the job runs");
    assert_eq!(first.set.len(), 2);
    assert!(matches!(first.set.end(), SetEnd::More));
    assert_eq!(
        decoding
            .as_ref()
            .expect("the decoding is back")
            .next_position(),
        2
    );

    // At the held value the job reads nothing; without the hold it reads the rest.
    let held = PayloadDecoding::next_set(&executor, &mut decoding, payload, limit)
        .await
        .expect("the job runs");
    assert_eq!(held.set.len(), 0);
    let rest = PayloadDecoding::next_set(
        &executor,
        &mut decoding,
        payload,
        SetLimit {
            messages: usize::MAX,
            before_position: None,
        },
    )
    .await
    .expect("the job runs");
    assert_eq!(rest.set.len(), 1);
    assert!(matches!(rest.set.end(), SetEnd::Ended));
}

#[nervix_primitives::test]
async fn a_payload_unfolds_into_any_number_of_messages() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "range(70000) | {user_id: .}");
    let mut builder = codec.schema().batch_builder(70_000);

    let decoded = decode(&codec, &mut builder, b"{}").await;

    assert!(decoded.failed.is_none());
    assert_eq!(decoded.appended, 70_000);
    let batch = builder.finish().expect("the batch should build");
    assert_eq!(batch.batch().num_rows(), 70_000);
}

#[nervix_primitives::test]
async fn a_set_is_charged_for_its_piece_and_every_message_it_holds() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".[]");
    let payload: &[u8] = br#"[{"user_id":1},{"user_id":2},{"user_id":3}]"#;
    let executor = Executor::default();
    let mut decoding = Some(
        PayloadDecoding::new(&codec, payload.len(), PieceHistory::default())
            .expect("the codec transforms on ingestion"),
    );

    let ChargedSet { set, charge } = PayloadDecoding::next_set(
        &executor,
        &mut decoding,
        payload,
        SetLimit {
            messages: usize::MAX,
            before_position: None,
        },
    )
    .await
    .expect("the job runs");

    // Before any message was produced, a payload's first piece is the whole payload.
    let piece: u64 = payload.len().arch_into();
    let mut messages = 0_u64;
    for message in &set.messages {
        messages += json_held_bytes(&message.value);
    }
    assert!(messages > 0);
    assert!(
        charge.bytes() >= piece + messages,
        "the charge of {} bytes covers the piece of {piece} and the messages of {messages}",
        charge.bytes()
    );
}

/// `count` JSON values, one per line, each with a distinct user id from 0.
fn json_lines(count: usize) -> Vec<u8> {
    let mut payload = Vec::new();
    for user_id in 0..count {
        payload.extend_from_slice(format!("{{\"user_id\":{user_id}}}\n").as_bytes());
    }
    payload
}

fn ids(count: usize) -> Vec<i64> {
    (0..count)
        .map(|id| i64::try_from(id).assured("the test counts fewer ids than an i64 holds"))
        .collect()
}

#[nervix_primitives::test]
async fn a_piece_after_the_first_takes_the_bytes_its_room_of_messages_took() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".");
    let payload = json_lines(1_000);
    let executor = Executor::default();
    let mut decoding = Some(
        PayloadDecoding::new(&codec, payload.len(), PieceHistory::default())
            .expect("the codec transforms on ingestion"),
    );
    let limit = SetLimit {
        messages: 2,
        before_position: None,
    };

    let first = PayloadDecoding::next_set(&executor, &mut decoding, &payload, limit)
        .await
        .expect("the job runs");
    let second = PayloadDecoding::next_set(&executor, &mut decoding, &payload, limit)
        .await
        .expect("the job runs");

    let whole: u64 = payload.len().arch_into();
    assert_eq!(first.set.len(), 2);
    assert!(
        first.charge.bytes() >= whole,
        "the first piece is the whole payload"
    );
    assert_eq!(second.set.len(), 2);
    // Beside its piece, the charge holds the messages and the last value read.
    let mut messages = 0_u64;
    for message in &second.set.messages {
        messages += json_held_bytes(&message.value);
    }
    let beside_messages = second.charge.bytes() - messages;
    assert!(
        beside_messages < whole / 10,
        "the second piece holds about two messages' bytes, not the {whole} bytes of the payload: \
         {beside_messages} bytes charged beside the messages"
    );
    assert_eq!(
        decoding
            .as_ref()
            .expect("the decoding is back")
            .next_position(),
        4
    );
}

/// A node whose relay class holds `relay`, with relay operations small enough for it.
fn narrow_relay_executor(relay: ByteUnit) -> Executor {
    Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            relay,
            ..MemoryBudgets::default()
        },
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(4),
            relay_decoded_bytes: ByteUnit::Kibibyte(4),
            relay_scratch_bytes: ByteUnit::Kibibyte(4),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("a relay class that holds two small relay operations is consistent")
}

#[nervix_primitives::test]
async fn a_payload_larger_than_the_relay_class_decodes_in_pieces() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".");
    let payload = json_lines(6_000);
    let executor = narrow_relay_executor(ByteUnit::Kibibyte(64));
    assert!(
        payload.len() > 64 * 1024,
        "the payload is larger than the relay class"
    );
    let mut builder = codec.schema().batch_builder(6_000);

    let decoded = decode_on(&executor, &codec, &mut builder, &payload, 1_024).await;

    assert!(decoded.failed.is_none(), "{:?}", decoded.failed);
    assert_eq!(decoded.appended, 6_000);
    assert!(decoded.sets > 1);
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        ids(6_000)
    );
}

#[nervix_primitives::test]
async fn a_value_larger_than_the_relay_class_fails_the_payload_after_the_values_before_it() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "{user_id: .user_id}");
    let executor = narrow_relay_executor(ByteUnit::Kibibyte(64));
    let mut payload = b"{\"user_id\":1}\n".to_vec();
    payload.extend_from_slice(
        format!("{{\"user_id\":2,\"pad\":\"{}\"}}\n", "x".repeat(100 * 1024)).as_bytes(),
    );
    payload.extend_from_slice(b"{\"user_id\":3}\n");
    let mut builder = codec.schema().batch_builder(3);

    let decoded = decode_on(&executor, &codec, &mut builder, &payload, usize::MAX).await;

    let error = decoded
        .failed
        .expect("a value larger than the relay class fails the payload");
    let CodecError::Unfold { position, cause } = error.current_context() else {
        panic!("the refusal places its cause in the payload: {error:?}");
    };
    assert_eq!(*position, UnfoldPosition::Input { input: 1 });
    assert!(
        matches!(
            cause.current_context(),
            CodecError::ValueExceedsMemory { .. }
        ),
        "{cause:?}"
    );
    assert!(
        matches!(
            cause.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::ExceedsBudget { class: "relay", .. })
        ),
        "the refusal names the class beneath: {cause:?}"
    );
    assert_eq!(decoded.appended, 1);
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        vec![1]
    );
}

/// The relay class's capacity on `executor`.
fn relay_capacity(executor: &Executor) -> u64 {
    executor.memory(MemoryClass::Relay).capacity_bytes
}

/// Holds all of the relay class on `executor` but `room` bytes, as other work would.
fn hold_relay_but(executor: &Executor, room: u64) -> Reservation {
    let held = relay_capacity(executor)
        .checked_sub(room)
        .assured("the test leaves less room than the class holds");
    executor
        .try_reserve(MemoryClass::Relay, held)
        .assured("an idle relay class grants the test's hold at once")
}

/// The first value of a job that finds no room beside its piece puts the value back and gives the
/// whole charge back, then waits for a larger charge, and runs again under it once room frees.
#[nervix_primitives::test]
async fn a_job_without_room_for_its_first_value_waits_for_a_larger_charge_and_runs_again() {
    let codec = unfolding_codec(CodecJaqFormat::Json, ".");
    let executor = narrow_relay_executor(ByteUnit::Kibibyte(64));
    let payload = json_lines(3);
    let piece: u64 = payload.len().arch_into();
    // Room for the first piece, the whole payload, and for nothing the job holds beside it.
    let held = hold_relay_but(&executor, piece);
    let waits = nervix_execution::CapacityWaits::new();
    let reporting = executor.reporting_waits_to(&waits);
    let decoding = PayloadDecoding::new(&codec, payload.len(), PieceHistory::default())
        .expect("the codec transforms on ingestion");
    let job = nervix_primitives::task::spawn(async move {
        let mut decoding = Some(decoding);
        let limit = SetLimit {
            messages: usize::MAX,
            before_position: None,
        };
        PayloadDecoding::next_set(&reporting, &mut decoding, &payload, limit).await
    });

    // The class reports no room while a charge waits in its queue, so the wait itself is what the
    // test observes before it frees room.
    nervix_primitives::time::timeout(std::time::Duration::from_secs(30), waits.began())
        .await
        .assured("the job waits for a larger charge");
    drop(held);
    let ChargedSet { set, charge } =
        nervix_primitives::time::timeout(std::time::Duration::from_secs(30), job)
            .await
            .assured("the job runs once room frees")
            .assured("the job's task joins")
            .expect("the job decodes the payload");

    assert_eq!(set.len(), 3);
    assert!(matches!(set.end(), SetEnd::Ended));
    assert!(
        charge.bytes() > piece,
        "the job ran again under a larger charge"
    );
    drop(charge);
    assert_eq!(
        executor.memory(MemoryClass::Relay).reserved_bytes,
        0,
        "the decoding keeps nothing once its set's charge is given back"
    );
}

/// A job that produced messages and then finds no room for its next value hands its messages back
/// and puts the value back, so the next job starts at that value.
#[nervix_primitives::test]
async fn a_job_without_room_after_its_first_messages_hands_them_back_at_a_value_boundary() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "{user_id: .user_id}");
    let executor = narrow_relay_executor(ByteUnit::Kibibyte(64));
    let mut payload = b"{\"user_id\":1}\n".to_vec();
    payload.extend_from_slice(
        format!("{{\"user_id\":2,\"pad\":\"{}\"}}\n", "x".repeat(2_048)).as_bytes(),
    );
    let piece: u64 = payload.len().arch_into();
    // Room for the piece, the small first value and its message, and not for the padded second
    // value beside them.
    let held = hold_relay_but(&executor, piece + 1_024);
    let mut decoding = Some(
        PayloadDecoding::new(&codec, payload.len(), PieceHistory::default())
            .expect("the codec transforms on ingestion"),
    );
    let limit = SetLimit {
        messages: usize::MAX,
        before_position: None,
    };

    let first = PayloadDecoding::next_set(&executor, &mut decoding, &payload, limit)
        .await
        .expect("the job runs");
    assert_eq!(first.set.len(), 1);
    assert!(matches!(first.set.end(), SetEnd::More));
    assert_eq!(
        decoding
            .as_ref()
            .expect("the decoding is back")
            .next_position(),
        1
    );
    drop(first);
    drop(held);

    let rest = PayloadDecoding::next_set(&executor, &mut decoding, &payload, limit)
        .await
        .expect("the job runs");
    assert_eq!(rest.set.len(), 1);
    assert!(matches!(rest.set.end(), SetEnd::Ended));
}

/// A value whose messages need more than the whole relay class, with the rest of its piece, runs
/// again in the least piece that reads it, and fails the payload there when even that piece
/// cannot hold them. Nothing after the value is read.
#[nervix_primitives::test]
async fn a_value_whose_messages_outgrow_the_relay_class_runs_in_its_least_piece_and_is_refused() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "range(.n) | {user_id: .}");
    let executor = narrow_relay_executor(ByteUnit::Kibibyte(64));
    let payload: &[u8] = b"{\"n\":100000}\n{\"n\":1}\n{\"n\":2}\n";
    let mut builder = codec.schema().batch_builder(3);

    let decoded = decode_on(&executor, &codec, &mut builder, payload, usize::MAX).await;

    let error = decoded
        .failed
        .expect("a value whose messages outgrow the class fails the payload");
    let CodecError::Unfold { position, cause } = error.current_context() else {
        panic!("the refusal places its cause in the payload: {error:?}");
    };
    assert_eq!(*position, UnfoldPosition::Input { input: 0 });
    assert!(
        matches!(
            cause.current_context(),
            CodecError::ValueExceedsMemory { .. }
        ),
        "{cause:?}"
    );
    assert!(
        matches!(
            cause.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::ExceedsBudget { class: "relay", .. })
        ),
        "the refusal names the class beneath: {cause:?}"
    );
    assert_eq!(decoded.appended, 0);
    assert_eq!(
        decoded.sets, 1,
        "the payload fails in its least piece's set"
    );
}

#[nervix_primitives::test]
async fn a_value_larger_than_the_pieces_before_it_is_read_whole() {
    let codec = unfolding_codec(CodecJaqFormat::Json, "{user_id: .user_id}");
    let mut payload = json_lines(50);
    payload.extend_from_slice(
        format!("{{\"user_id\":50,\"pad\":\"{}\"}}\n", "x".repeat(50 * 1024)).as_bytes(),
    );
    for user_id in 51..60 {
        payload.extend_from_slice(format!("{{\"user_id\":{user_id}}}\n").as_bytes());
    }
    let mut builder = codec.schema().batch_builder(60);

    let decoded = decode_with_room(&codec, &mut builder, &payload, 4).await;

    assert!(decoded.failed.is_none(), "{:?}", decoded.failed);
    assert_eq!(decoded.appended, 60);
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        ids(60)
    );
}

#[nervix_primitives::test]
async fn a_cbor_payload_cut_into_pieces_decodes_every_item_once() {
    let codec = unfolding_codec(CodecJaqFormat::Cbor, ".");
    let mut payload = Vec::new();
    for user_id in 0..500 {
        ciborium::into_writer(&serde_json::json!({"user_id": user_id}), &mut payload)
            .assured("a JSON value has a CBOR encoding");
    }
    let mut builder = codec.schema().batch_builder(500);

    let decoded = decode_with_room(&codec, &mut builder, &payload, 7).await;

    assert!(decoded.failed.is_none(), "{:?}", decoded.failed);
    assert_eq!(decoded.appended, 500);
    assert_eq!(
        user_ids(&builder.finish().expect("the batch should build")),
        ids(500)
    );
}

#[test]
fn a_json_value_holds_the_text_of_its_strings_and_a_node_for_every_member() {
    let node: u64 = size_of::<JsonValue>().arch_into();
    let text = "x".repeat(4_096);
    let value = serde_json::json!({"text": text, "items": [1, 2, 3]});
    assert!(json_held_bytes(&value) >= 4_096 + 5 * node);
    assert_eq!(json_held_bytes(&serde_json::json!(null)), node);
}

#[test]
fn a_codec_without_an_ingestion_program_decodes_no_payload_here() {
    let schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("event"),
        fields: vec![SchemaField {
            name: named("user_id"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    }));
    let transformations = CodecJaqTransformations {
        on_ingestion: None,
        on_emitting: Some(".".to_string()),
        on_emitting_batch: None,
    };
    let codec = compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("emitting_codec"),
            wire_format: CodecWireFormat::JaqNative {
                format: CodecJaqFormat::Json,
                transformations: transformations.clone(),
            },
            schema: named("event"),
            encoding_rules: Vec::new(),
        },
        schema,
        ResolvedCodecWireFormat::JaqNative {
            format: CodecJaqFormat::Json,
            transformations: &transformations,
        },
    )
    .assured("a JAQ codec with only an emitting program compiles");
    assert!(PayloadDecoding::new(&codec, 2, PieceHistory::default()).is_err());
}
