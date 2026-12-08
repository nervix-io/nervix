//! Checks of the MongoDB collection emitter through its production owners.
//!
//! Layer: test harness.
//! - **Owns.** The driver cause an infrastructure report keeps without document text, the
//!   server codes that refuse a document for good, the account mixed, failed and
//!   write-concern-failed writes give of each document with the registered
//!   `mongodb-write-answers` property, the BSON each mapped field becomes and the rows whose
//!   values it refuses, the measure of an insert, an upsert and the document limit, the wait a
//!   pending checkout publishes, and an emitter's open from the lease its host gives it.
//! - **Depends on.** The production emitter, client and checkout owners, the fake connectors'
//!   emitter host and pooled-client waits, vocabulary values, Arrow arrays and schemas, the
//!   `mongodb` driver's error, event and result types, the primitives boundary's shared
//!   ownership and one-shot channel, and Bolero.
//! - **Must not know.** A live server, cluster state or graph execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
use std::{
    future::{Future, pending},
    pin::pin,
    task::{Context, Waker},
};

use arrow_array::types::UInt64Type;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use mongodb::{
    bson::from_document,
    error::{BulkWriteError, InsertManyError, WriteConcernError, WriteError},
    event::cmap::CmapEvent,
    results::{DeleteResult, InsertOneResult, UpdateResult, VerboseBulkWriteResult},
};
use nervix_connector_fake::FakePooledClientWaits;
use nervix_models::{MessageErrorOperation, RejectedErrorClass};
use nervix_primitives::sync::{StdArc, oneshot};

use super::*;

fn events_collection() -> MongoDbCollectionName {
    MongoDbCollectionName::parse("events").assured("the fixture uses a valid collection name")
}

fn apply_failed_write(
    operation: &'static str,
    rows: &[WrittenRow],
    error: DriverError,
    outcome: &mut PerRecordOutcome<EmitterRecordPosition>,
) -> bool {
    MongoDbCollectionEmitter::apply_failed_write(
        &events_collection(),
        operation,
        rows,
        error,
        outcome,
    )
}

fn command_error(code: i32) -> DriverError {
    let error = mongodb::bson::from_document(doc! {
        "code": code,
        "codeName": "FixtureCommandError",
        "errmsg": "private MongoDB response detail",
    })
    .assured("the test BSON has a command error's fields");
    DriverError::from(ErrorKind::Command(error))
}

/// Every declared kind of response and arbitrary unmatched numbers travel through the same
/// write outcome code. A command without document answers never settles the rows it carried.
#[test]
fn bolero_mongodb_command_codes_keep_their_declared_outcomes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(16)
        .with_type::<i32>()
        .for_each(|generated| {
            for code in [
                13,
                18,
                26,
                121,
                361,
                10334,
                11000,
                i32::MIN,
                i32::MAX,
                *generated,
            ] {
                let expected = match code {
                    13 | 18 | 26 | 361 => ConnectorOutcome::Misconfiguration,
                    121 | 10334 | 11000 => ConnectorOutcome::RecordRejection,
                    _ => ConnectorOutcome::Transient,
                };
                assert_eq!(code_outcome(code), expected);
                let mut outcome = PerRecordOutcome::empty();
                let recheck = apply_failed_write(
                    "insert_many request",
                    &[written_row(0)],
                    command_error(code),
                    &mut outcome,
                );
                assert_eq!(recheck, code == 26 || code == 361);
                let outcome = outcome.into_parts();
                assert!(outcome.delivered.is_empty());
                assert!(outcome.rejected.is_empty());
                let report = outcome
                    .infrastructure_error
                    .assured("the server refused the request as a whole");
                let expected_request = if expected == ConnectorOutcome::Misconfiguration {
                    ConnectorOutcome::Misconfiguration
                } else {
                    ConnectorOutcome::Transient
                };
                assert_eq!(report.current_context().outcome(), expected_request);
                let code_attachment = ExternalErrorCode::new(code.to_string());
                assert_eq!(
                    report.downcast_ref::<ExternalErrorCode>(),
                    code_attachment.as_ref()
                );
                let entity = report.downcast_ref::<MissingExternalEntity>();
                assert_eq!(entity.is_some(), code == 26 || code == 361);
                if let Some(entity) = entity {
                    assert_eq!(entity.name, "events");
                }
                assert!(!format!("{report:#}").contains("private MongoDB response detail"));
            }
        });
}

#[test]
fn infrastructure_reports_retain_driver_causes_without_document_text() {
    let mut outcome = PerRecordOutcome::empty();
    let driver = DriverError::from(std::io::Error::new(
        std::io::ErrorKind::ConnectionRefused,
        "confidential driver detail",
    ));
    apply_failed_write("insert_many request", &[], driver, &mut outcome);
    let failure = outcome
        .into_parts()
        .infrastructure_error
        .expect("request failed");
    let cause = failure
        .downcast_ref::<MongoRequestFailure>()
        .expect("typed driver cause");
    let ErrorKind::Io(io) = cause.driver.kind.as_ref() else {
        panic!("I/O cause retained")
    };
    assert_eq!(io.kind(), std::io::ErrorKind::ConnectionRefused);
    let rendered = format!("{failure:#}");
    assert!(rendered.contains("connection refused"), "{rendered}");
    assert!(
        !rendered.contains("confidential driver detail"),
        "{rendered}"
    );
}

#[test]
fn classifies_only_definitive_document_write_codes_as_record_errors() {
    for code in [121, 10334, 11000] {
        assert!(
            is_record_write_error(code),
            "{code} should be a definitive document error"
        );
    }
    for code in [2, 6, 7, 50, 64, 89, 91, 11600, 11602, 16755] {
        assert!(
            !is_record_write_error(code),
            "{code} requires infrastructure retry"
        );
    }
}

#[test]
fn mixed_mongodb_write_results_preserve_successes_and_record_rejections() {
    let mut outcome = PerRecordOutcome::empty();
    let rows = [10, 11, 12].map(|row_index| WrittenRow {
        position: EmitterRecordPosition {
            batch_index: 7,
            row_index,
        },
        occurred_at: Timestamp::from_unix_nanos(3),
    });

    let insert_error: InsertManyError = mongodb::bson::from_document(doc! {
        "writeErrors": [
            { "index": 1, "code": 11000, "errmsg": "E11000 duplicate key error" },
            { "index": 2, "code": 91, "errmsg": "The server is in quiesce mode" },
        ],
    })
    .expect("a server's insert reply deserializes");

    apply_failed_write(
        "insert_many request",
        &rows,
        DriverError::from(ErrorKind::InsertMany(insert_error)),
        &mut outcome,
    );

    let outcome = outcome.into_parts();
    assert_eq!(
        outcome.delivered,
        [EmitterRecordPosition {
            batch_index: 7,
            row_index: 10,
        }]
    );
    assert_eq!(outcome.rejected.len(), 1);
    assert_eq!(
        outcome.rejected[0].id,
        EmitterRecordPosition {
            batch_index: 7,
            row_index: 11,
        }
    );
    assert_eq!(
        outcome.rejected[0].error.external_code,
        ExternalErrorCode::new("11000"),
        "the refused document carries the server's write code"
    );
    let failure = outcome
        .infrastructure_error
        .expect("the document the server did not refuse for good fails the write");
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("91").as_ref(),
        "the retried write keeps the code the server refused its other document with"
    );
}

/// A document the server refused as larger than its document limit is over the destination's
/// limit with the server's code; a document it refused for another reason is refused.
#[test]
fn a_document_the_server_refuses_for_its_size_is_over_the_destination_limit() {
    let mut outcome = PerRecordOutcome::empty();
    let rows = [20, 21].map(|row_index| WrittenRow {
        position: EmitterRecordPosition {
            batch_index: 7,
            row_index,
        },
        occurred_at: Timestamp::from_unix_nanos(3),
    });
    let insert_error: InsertManyError = mongodb::bson::from_document(doc! {
        "writeErrors": [
            { "index": 0, "code": 10334, "errmsg": "BSONObjectTooLarge" },
            { "index": 1, "code": 11000, "errmsg": "E11000 duplicate key error" },
        ],
    })
    .expect("a server's insert reply deserializes");

    apply_failed_write(
        "insert_many request",
        &rows,
        DriverError::from(ErrorKind::InsertMany(insert_error)),
        &mut outcome,
    );

    let outcome = outcome.into_parts();
    let rejected = outcome
        .rejected
        .iter()
        .map(|rejected| {
            (
                rejected.id.row_index,
                rejected.error.class,
                rejected.error.external_code.clone(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rejected,
        vec![
            (
                20,
                RejectedErrorClass::DestinationLimit,
                ExternalErrorCode::new("10334")
            ),
            (
                21,
                RejectedErrorClass::Refused,
                ExternalErrorCode::new("11000")
            ),
        ]
    );
}

/// A request the server failed with a command error keeps the server's code, which a write
/// the emitter gives up on reports as `error.external_code`; a failure no server answered has
/// none.
#[test]
fn a_failed_request_keeps_the_code_its_server_answered_with() {
    let command: mongodb::error::CommandError = mongodb::bson::from_document(doc! {
        "code": 50,
        "codeName": "MaxTimeMSExpired",
        "errmsg": "operation exceeded time limit",
    })
    .expect("a server's command error deserializes");
    let answered = MongoRequestFailure::new(
        "insert_many",
        DriverError::from(ErrorKind::Command(command)),
    )
    .write_report(&events_collection());
    assert_eq!(
        answered.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("50").as_ref()
    );

    let unanswered = MongoRequestFailure::new(
        "insert_many",
        DriverError::from(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "refused",
        )),
    )
    .write_report(&events_collection());
    assert_eq!(unanswered.downcast_ref::<ExternalErrorCode>(), None);
}

#[test]
fn encodes_each_mapped_field_from_the_row_it_holds() {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("at", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            StdArc::new(Int64Array::from(vec![Some(7), None])),
            StdArc::new(Float64Array::from(vec![Some(1.5), Some(2.0)])),
            StdArc::new(StringArray::from(vec![Some("first"), Some("second")])),
            StdArc::new(TimestampNanosecondArray::from(vec![
                Some(1_700_000_000_123_456_789),
                None,
            ])),
        ],
    )
    .expect("the mapped batch should build");
    let names = [
        "id".to_string(),
        "score".to_string(),
        "name".to_string(),
        "at".to_string(),
    ];

    let columns = MappedBsonColumns::new(&batch, &names).expect("columns should be mapped");

    assert_eq!(
        columns.document(0).expect("the first row should encode"),
        doc! {
            "id": 7_i64,
            "score": 1.5_f64,
            "name": "first",
            "at": mongodb::bson::DateTime::from_millis(1_700_000_000_123),
        }
    );
    assert_eq!(
        columns.document(1).expect("the second row should encode"),
        doc! {
            "id": Bson::Null,
            "score": 2.0_f64,
            "name": "second",
            "at": Bson::Null,
        }
    );
}

#[test]
fn rejects_only_the_row_whose_unsigned_value_has_no_bson_integer() {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("count", DataType::UInt64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            StdArc::new(UInt64Array::from(vec![
                Some(u64::try_from(i64::MAX).expect("the signed maximum is unsigned")),
                Some(u64::MAX),
                None,
            ])),
            StdArc::new(StringArray::from(vec![
                Some("representable"),
                Some("out-of-range"),
                Some("genuine-null"),
            ])),
        ],
    )
    .expect("the mapped batch should build");
    let names = ["count".to_string(), "name".to_string()];

    let columns = MappedBsonColumns::new(&batch, &names).expect("columns should be mapped");

    assert_eq!(
        columns
            .document(0)
            .expect("the signed maximum should encode"),
        doc! { "count": i64::MAX, "name": "representable" }
    );
    let rejected = columns
        .document(1)
        .expect_err("an unsigned value above the signed range has no BSON integer");
    assert!(matches!(
        rejected,
        UnencodableMappedValue::UnsignedIntegerRange { ref field } if field == "count"
    ));
    assert_eq!(
        columns.document(2).expect("a genuine null should encode"),
        doc! { "count": Bson::Null, "name": "genuine-null" }
    );
}

#[test]
fn reports_a_rejected_value_without_the_value_it_refused() {
    let rejected = UnencodableMappedValue::UnsignedIntegerRange {
        field: "MongoUser_ID".to_string(),
    };

    let record = rejected.rejected(
        EmitterRecordPosition {
            batch_index: 2,
            row_index: 5,
        },
        Timestamp::from_unix_nanos(11),
    );

    assert_eq!(
        record.id,
        EmitterRecordPosition {
            batch_index: 2,
            row_index: 5,
        }
    );
    assert_eq!(record.error.class, RejectedErrorClass::Validation);
    assert_eq!(record.error.operation, MessageErrorOperation::Values);
    assert_eq!(
        record
            .error
            .fields
            .iter()
            .map(FieldPath::as_str)
            .collect::<Vec<_>>(),
        ["mongodb.MongoUser_ID"]
    );
    assert_eq!(
        record.error.message,
        "MongoDB VALUES field 'MongoUser_ID' holds an unsigned integer above the BSON signed \
         64-bit range"
    );
}

fn written_row(row_index: usize) -> WrittenRow {
    WrittenRow {
        position: EmitterRecordPosition {
            batch_index: 0,
            row_index,
        },
        occurred_at: Timestamp::from_unix_nanos(1),
    }
}

/// The write concern error a single-member replica set reports for a write that asks for a
/// second data-bearing member, after it applied the write.
fn unsatisfiable_write_concern() -> WriteConcernError {
    mongodb::bson::from_document(doc! {
        "code": 100,
        "codeName": "UnsatisfiableWriteConcern",
        "errmsg": "Not enough data-bearing nodes",
    })
    .expect("a server's write concern error deserializes")
}

/// An unordered insert whose write concern failed still applied every document it did not
/// refuse, so those are delivered and only the refused one is rejected: resending them would
/// store them twice. The write still fails, so the host retries what remains on its backoff.
#[test]
fn an_insert_whose_write_concern_failed_delivers_the_documents_it_wrote() {
    let rows = [written_row(0), written_row(1), written_row(2)];
    let mut insert_error: InsertManyError = mongodb::bson::from_document(doc! {
        "writeErrors": [{ "index": 1, "code": 11000, "errmsg": "E11000 duplicate key error" }],
    })
    .expect("a server's insert reply deserializes");
    insert_error.write_concern_error = Some(unsatisfiable_write_concern());
    let mut outcome = PerRecordOutcome::empty();

    apply_failed_write(
        "insert_many request",
        &rows,
        DriverError::from(ErrorKind::InsertMany(insert_error)),
        &mut outcome,
    );

    let outcome = outcome.into_parts();
    assert_eq!(outcome.delivered, [rows[0].position, rows[2].position]);
    assert_eq!(outcome.rejected.len(), 1);
    assert_eq!(outcome.rejected[0].id, rows[1].position);
    assert!(
        outcome.infrastructure_error.is_some(),
        "a write concern the server could not satisfy fails the write"
    );
}

/// A bulk write whose write concern failed reports a result for every upsert it applied, so
/// those are delivered, a refused one is rejected, and a row it reported nothing for is left
/// unresolved for the host to retry.
#[test]
fn a_bulk_write_whose_write_concern_failed_delivers_the_upserts_it_wrote() {
    let rows = [
        written_row(0),
        written_row(1),
        written_row(2),
        written_row(3),
    ];
    let mut written = VerboseBulkWriteResult::default();
    written.update_results.insert(0, UpdateResult::default());
    written.update_results.insert(2, UpdateResult::default());
    let mut bulk_error = BulkWriteError::default();
    bulk_error.partial_result = Some(PartialBulkWriteResult::Verbose(written));
    bulk_error.write_errors.insert(
        1,
        mongodb::bson::from_document::<WriteError>(doc! {
            "code": 11000,
            "errmsg": "E11000 duplicate key error",
        })
        .expect("a server's write error deserializes"),
    );
    bulk_error
        .write_concern_errors
        .push(unsatisfiable_write_concern());
    let mut outcome = PerRecordOutcome::empty();

    apply_failed_write(
        "bulk_write request",
        &rows,
        DriverError::from(ErrorKind::BulkWrite(bulk_error)),
        &mut outcome,
    );

    let outcome = outcome.into_parts();
    assert_eq!(outcome.delivered, [rows[0].position, rows[2].position]);
    assert_eq!(outcome.rejected.len(), 1);
    assert_eq!(outcome.rejected[0].id, rows[1].position);
    assert!(
        outcome.infrastructure_error.is_some(),
        "the unanswered upsert and the write concern fail the write"
    );
}

/// The write concern failure names the request and the server's code, which is what an
/// emitter reports as its transient error.
#[test]
fn a_write_concern_failure_names_the_request_and_the_server_code() {
    let rows = [written_row(0)];
    let mut insert_error: InsertManyError =
        mongodb::bson::from_document(doc! {}).expect("an empty insert reply deserializes");
    insert_error.write_concern_error = Some(unsatisfiable_write_concern());
    let mut outcome = PerRecordOutcome::empty();

    apply_failed_write(
        "insert_many request",
        &rows,
        DriverError::from(ErrorKind::InsertMany(insert_error)),
        &mut outcome,
    );

    let outcome = outcome.into_parts();
    assert_eq!(outcome.delivered, [rows[0].position]);
    let failure = outcome
        .infrastructure_error
        .expect("the write concern fails the write");
    assert_eq!(
        failure_message(&failure),
        Some("MongoDB insert_many write concern failed with code 100 (UnsatisfiableWriteConcern)")
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("100").as_ref()
    );
}

#[test]
fn a_write_concern_without_a_code_name_retains_its_numeric_code() {
    use meticulous::OptionExt as _;

    let rows = [written_row(0)];
    let mut write_concern = unsatisfiable_write_concern();
    write_concern.code_name.clear();
    let answers = WriteAnswers::new(FailedRequest::InsertMany, Some(&write_concern));
    let mut outcome = PerRecordOutcome::empty();

    answers.apply(&rows, &mut outcome, None);

    let outcome = outcome.into_parts();
    assert_eq!(outcome.delivered, [rows[0].position]);
    assert!(outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .assured("the unsatisfied write concern always fails the request");
    assert_eq!(
        failure_message(&failure),
        Some("MongoDB insert_many write concern failed with code 100")
    );
}

/// The message an emitter reports for `failure`: its first printable attachment.
fn failure_message(failure: &Report<EmitterWriteError>) -> Option<&str> {
    for frame in failure.frames() {
        if let Some(message) = frame.downcast_ref::<String>() {
            return Some(message);
        }
    }
    None
}

/// The codes a generated refusal carries: each code a document is rejected for, then codes of
/// failures the host retries.
const REFUSAL_CODES: [i32; 9] = [121, 10334, 11000, 2, 64, 91, 11600, 11602, 361];

/// The codes a generated write concern failure carries: a write concern that timed out, one
/// the set can never satisfy, an unknown write concern mode, and a primary that shut down or
/// stepped down after it applied the write.
const WRITE_CONCERN_CODES: [i32; 5] = [64, 100, 79, 91, 11602];

/// One more than the largest index a generated answer names, beyond the twelve rows the
/// largest generated write carries, so some answers name documents the write never carried.
const ANSWERED_INDEXES: u8 = 16;

/// A refusal a server reports for a failed write: the document it names and its code.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedRefusal {
    document: u8,
    code: u8,
}

impl GeneratedRefusal {
    fn document(&self) -> usize {
        usize::from(self.document % ANSWERED_INDEXES)
    }

    fn code(&self) -> i32 {
        REFUSAL_CODES[usize::from(self.code) % REFUSAL_CODES.len()]
    }
}

/// A failed unordered write of one to twelve rows and everything a server may answer for it:
/// the operations a bulk write reports it applied, refusals, repeated refusals of one
/// document of an insert, answers naming documents beyond the write, and a write concern
/// failure.
#[derive(Debug, bolero::TypeGenerator)]
struct FailedWriteCase {
    rows: u8,
    bulk_write: bool,
    /// The operations a bulk write applied, each byte naming its index and which kind of
    /// result reports it.
    #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=16))]
    applied: Vec<u8>,
    #[generator(bolero::generator::produce_with::<Vec<GeneratedRefusal>>().len(0_usize..=16))]
    refusals: Vec<GeneratedRefusal>,
    write_concern: Option<u8>,
}

impl FailedWriteCase {
    fn rows(&self) -> Vec<WrittenRow> {
        let count = usize::from(self.rows % 12) + 1;
        (0..count).map(written_row).collect()
    }

    fn write_concern_error(&self) -> Option<WriteConcernError> {
        let code =
            WRITE_CONCERN_CODES[usize::from(self.write_concern?) % WRITE_CONCERN_CODES.len()];
        let error = mongodb::bson::from_document(doc! {
            "code": code,
            "codeName": "GeneratedWriteConcernFailure",
            "errmsg": "generated write concern failure",
        })
        .expect("a generated write concern error deserializes");
        Some(error)
    }

    /// The driver's error for this write, exactly as the emitter receives it.
    fn driver_error(&self) -> DriverError {
        if !self.bulk_write {
            let mut write_errors = Vec::with_capacity(self.refusals.len());
            for refusal in &self.refusals {
                write_errors.push(doc! {
                    "index": i64::try_from(refusal.document()).expect("an index fits i64"),
                    "code": refusal.code(),
                    "errmsg": "generated refusal",
                });
            }
            let mut insert_error: InsertManyError =
                mongodb::bson::from_document(doc! { "writeErrors": write_errors })
                    .expect("a generated insert reply deserializes");
            insert_error.write_concern_error = self.write_concern_error();
            return DriverError::from(ErrorKind::InsertMany(insert_error));
        }
        let mut results = VerboseBulkWriteResult::default();
        for applied in &self.applied {
            let index = usize::from(applied % ANSWERED_INDEXES);
            match applied / ANSWERED_INDEXES % 3 {
                0 => {
                    results
                        .insert_results
                        .insert(index, InsertOneResult::default());
                }
                1 => {
                    results
                        .update_results
                        .insert(index, UpdateResult::default());
                }
                _ => {
                    results
                        .delete_results
                        .insert(index, DeleteResult::default());
                }
            }
        }
        let mut bulk_error = BulkWriteError::default();
        bulk_error.partial_result = Some(PartialBulkWriteResult::Verbose(results));
        for refusal in &self.refusals {
            let write_error = mongodb::bson::from_document::<WriteError>(doc! {
                "code": refusal.code(),
                "errmsg": "generated refusal",
            })
            .expect("a generated write error deserializes");
            bulk_error
                .write_errors
                .insert(refusal.document(), write_error);
        }
        bulk_error
            .write_concern_errors
            .extend(self.write_concern_error());
        DriverError::from(ErrorKind::BulkWrite(bulk_error))
    }

    /// Every code the server reported for each refused document. A bulk write reports one
    /// refusal per operation, its last; an insert reports each refusal it made.
    fn reported_refusals(&self) -> BTreeMap<usize, Vec<i32>> {
        let mut reported = BTreeMap::<usize, Vec<i32>>::new();
        for refusal in &self.refusals {
            let codes = reported.entry(refusal.document()).or_default();
            if self.bulk_write {
                codes.clear();
            }
            codes.push(refusal.code());
        }
        reported
    }

    /// The operations a bulk write reports it applied.
    fn reported_applied(&self) -> BTreeSet<usize> {
        let mut applied = BTreeSet::new();
        if self.bulk_write {
            for operation in &self.applied {
                applied.insert(usize::from(operation % ANSWERED_INDEXES));
            }
        }
        applied
    }
}

/// Every row of a failed unordered write is answered once, exactly as the server's answers
/// decide it: delivered when the server applied it and refused it nowhere, rejected when one
/// refusal for good names it, and otherwise left unresolved. The write fails exactly when a
/// row is unresolved, an answer names a document beyond the write, or the write concern
/// failed, and that failure names the request and the write concern's code.
#[test]
fn bolero_failed_write_answers_partition_the_write() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .with_type::<FailedWriteCase>()
        .for_each(|case| {
            let rows = case.rows();
            let mut outcome = PerRecordOutcome::empty();
            if case.bulk_write {
                apply_failed_write(
                    "bulk_write request",
                    &rows,
                    case.driver_error(),
                    &mut outcome,
                );
            } else {
                apply_failed_write(
                    "insert_many request",
                    &rows,
                    case.driver_error(),
                    &mut outcome,
                );
            }
            let outcome = outcome.into_parts();

            let refusals = case.reported_refusals();
            let applied = case.reported_applied();
            let mut delivered = Vec::new();
            let mut rejected = Vec::new();
            let mut unresolved = false;
            for (index, row) in rows.iter().enumerate() {
                let codes: &[i32] = match refusals.get(&index) {
                    Some(codes) => codes,
                    None => &[],
                };
                match codes {
                    [code @ (121 | 10334 | 11000)] => {
                        rejected.push((row.position, *code));
                    }
                    [] if !case.bulk_write || applied.contains(&index) => {
                        delivered.push(row.position);
                    }
                    _ => unresolved = true,
                }
            }
            let names_foreign_document = refusals.range(rows.len()..).next().is_some()
                || applied.range(rows.len()..).next().is_some();

            assert_eq!(outcome.delivered, delivered);
            let mut observed_rejections = Vec::with_capacity(outcome.rejected.len());
            for rejection in &outcome.rejected {
                observed_rejections.push((rejection.id, rejection.error.message.clone()));
            }
            let mut expected_rejections = Vec::with_capacity(rejected.len());
            for (position, code) in rejected {
                expected_rejections.push((
                    position,
                    format!("MongoDB rejected document with code {code}"),
                ));
            }
            // The reference answers each row once, so equal answers answer each row once too.
            assert_eq!(observed_rejections, expected_rejections);

            let request = if case.bulk_write {
                "bulk_write"
            } else {
                "insert_many"
            };
            let mut missing_collection = false;
            for codes in refusals.values() {
                if codes.contains(&361) {
                    missing_collection = true;
                }
            }
            let expected_failure = match case.write_concern_error() {
                // A refusal for the missing collection fails the request as a misconfiguration,
                // which a write concern failure beside it never replaces.
                _ if missing_collection => Some(format!("MongoDB {request} request failed")),
                Some(write_concern) => Some(format!(
                    "MongoDB {request} write concern failed with code {} \
                     (GeneratedWriteConcernFailure)",
                    write_concern.code
                )),
                None if unresolved || names_foreign_document => {
                    Some(format!("MongoDB {request} request failed"))
                }
                None => None,
            };
            match (&outcome.infrastructure_error, &expected_failure) {
                (Some(failure), Some(expected)) => {
                    assert_eq!(failure_message(failure), Some(expected.as_str()));
                    assert_eq!(
                        failure.downcast_ref::<MissingExternalEntity>().is_some(),
                        missing_collection
                    );
                }
                (None, None) => {}
                (observed, expected) => {
                    panic!("the write failed as {observed:?}, but should fail as {expected:?}");
                }
            }
        });
}

/// An inserted document is measured as the driver writes it, with the `_id` it prepends to a
/// document that has none, so a scenario's `MAX SIZE` can be written to the byte.
#[test]
fn measures_a_document_as_it_is_stored() {
    let generated = StorableDocument::new(written_row(0), doc! { "seq": 1_i64, "note": "abc" })
        .expect("a small document is storable");
    let given = StorableDocument::new(
        written_row(1),
        doc! { "_id": 7_i64, "seq": 1_i64, "note": "abc" },
    )
    .expect("a small document is storable");

    assert_eq!(generated.stored_bytes, 49);
    let mut with_id = doc! { "_id": mongodb::bson::oid::ObjectId::new() };
    with_id.extend(generated.document.clone());
    assert_eq!(
        generated.stored_bytes,
        u64::try_from(
            RawDocumentBuf::from_document(&with_id)
                .expect("the test document encodes")
                .as_bytes()
                .len()
        )
        .expect("a test document fits u64")
    );
    assert_eq!(
        given.stored_bytes,
        u64::try_from(given.raw.as_bytes().len()).expect("a test document fits u64")
    );
}

#[test]
fn a_document_above_the_server_limit_is_unstorable() {
    let note = "x".repeat(16 * 1024 * 1024);

    let rejected = StorableDocument::new(written_row(0), doc! { "note": note });

    let Err(UnstorableDocument::AboveDocumentLimit { stored_bytes }) = rejected else {
        panic!("a document above 16 MiB must be unstorable");
    };
    assert!(stored_bytes > MONGODB_MAX_DOCUMENT_BYTES);
    assert!(
        UnstorableDocument::AboveDocumentLimit { stored_bytes }
            .to_string()
            .contains("16777216"),
        "the rejection names the server's document limit"
    );
}

#[test]
fn an_upsert_measures_its_filter_and_update_documents() {
    let document = StorableDocument::new(written_row(0), doc! { "seq": 1_i64, "note": "a" })
        .expect("a small document is storable");

    let upsert = ConflictUpsert::new(
        document,
        &MongoDbConflictAction::DoUpdate {
            target: vec!["seq".to_string()],
        },
    )
    .expect("the upsert builds");

    let filter = RawDocumentBuf::from_document(&upsert.filter)
        .expect("the filter encodes")
        .as_bytes()
        .len();
    let update = RawDocumentBuf::from_document(&upsert.update)
        .expect("the update encodes")
        .as_bytes()
        .len();
    assert_eq!(upsert.filter, doc! { "seq": 1_i64 });
    assert_eq!(
        upsert.update,
        doc! { "$set": { "note": "a" }, "$setOnInsert": { "seq": 1_i64 } }
    );
    assert_eq!(
        upsert.measured_bytes,
        u64::try_from(filter + update).expect("a test upsert fits u64")
    );
}

#[test]
fn writes_bytes_as_binary_data_and_fixed_size_arrays_as_arrays() {
    let pairs = FixedSizeListArray::try_new(
        StdArc::new(Field::new("item", DataType::Int64, false)),
        2,
        StdArc::new(Int64Array::from(vec![1, 10])),
        None,
    )
    .expect("one row of two elements builds");
    let raw = BinaryArray::from(vec![b"\x00\xff".as_slice()]);
    let schema = StdArc::new(Schema::new(vec![
        Field::new("pair", pairs.data_type().clone(), true),
        Field::new("raw", DataType::Binary, true),
    ]));
    let batch = RecordBatch::try_new(schema, vec![StdArc::new(pairs), StdArc::new(raw)])
        .expect("the mapped batch should build");
    let names = ["pair".to_string(), "raw".to_string()];

    let columns = MappedBsonColumns::new(&batch, &names).expect("columns should be mapped");

    assert_eq!(
        columns.document(0).expect("the row should encode"),
        doc! {
            "pair": [1_i64, 10_i64],
            "raw": Binary { subtype: BinarySubtype::Generic, bytes: vec![0x00, 0xff] },
        }
    );
}

#[test]
fn rejects_the_row_whose_nested_unsigned_element_has_no_bson_integer() {
    let counts = ListArray::from_iter_primitive::<UInt64Type, _, _>(vec![
        Some(vec![Some(1_u64), Some(2_u64)]),
        Some(vec![Some(3_u64), Some(u64::MAX)]),
    ]);
    let schema = StdArc::new(Schema::new(vec![Field::new(
        "counts",
        counts.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![StdArc::new(counts)])
        .expect("the mapped batch should build");
    let names = ["counts".to_string()];

    let columns = MappedBsonColumns::new(&batch, &names).expect("columns should be mapped");

    assert_eq!(
        columns
            .document(0)
            .expect("a list of representable elements should encode"),
        doc! { "counts": [1_i64, 2_i64] }
    );
    let rejected = columns
        .document(1)
        .expect_err("a list element above the signed range has no BSON integer");
    assert!(matches!(
        rejected,
        UnencodableMappedValue::UnsignedIntegerRange { ref field } if field == "counts"
    ));
}

/// The configuration of an emitter whose client names a port that refuses every connection,
/// so a request through it ends once the driver's server selection runs out of its deadline.
fn collection_config() -> MongoDbCollectionEmitterConfig {
    MongoDbCollectionEmitterConfig {
        config: vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: "mongodb://127.0.0.1:1/events?serverSelectionTimeoutMS=200".to_string(),
        }],
        collection: events_collection(),
        conflict_action: MongoDbConflictAction::None,
        batch: EmitterBatchPolicy {
            max_messages: nervix_models::BatchMessageLimit::try_from(3_u32)
                .expect("three is a valid message limit"),
            max_size: "1KiB".parse().expect("1KiB is a valid size"),
        },
    }
}

/// The client `config` declares, constructed without a connection as the driver does until its
/// first request.
async fn unconnected_client(config: &[ClientConfigEntry]) -> MongoDbClient {
    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .expect("the default execution configuration is valid");
    let prepared = MongoDbClientConfiguration::parse(config)
        .expect("the address is a valid MongoDB connection string")
        .into_options()
        .prepare(&executor)
        .await
        .expect("a client without TLS files needs no identity preparation");
    MongoDbClient::from_prepared(prepared, &executor)
        .await
        .expect("the driver constructs a client without connecting")
}

fn checkout_started() -> CmapEvent {
    CmapEvent::ConnectionCheckoutStarted(
        from_document(doc! {}).assured("the checkout event's address has a default"),
    )
}

fn checked_out() -> CmapEvent {
    CmapEvent::ConnectionCheckedOut(
        from_document(doc! {}).assured("the driver defaults checkout event fields"),
    )
}

#[nervix_primitives::test]
async fn a_checkout_that_finishes_in_one_poll_publishes_no_wait() {
    let client = Arc::new(unconnected_client(&collection_config().config).await);
    let waits = FakePooledClientWaits::default();
    let lease = PooledClientLease::new(client, waits.clone(), ());
    let mut command = pin!(checkout_wait::observe(&lease, async {
        checkout_wait::on_event(checkout_started());
        checkout_wait::on_event(checked_out());
        pending::<()>().await;
    }));
    let mut context = Context::from_waker(Waker::noop());

    assert!(command.as_mut().poll(&mut context).is_pending());
    assert_eq!(waits.observations().begun, 0);
}

#[nervix_primitives::test]
async fn a_pending_checkout_is_reported_until_success_failure_or_cancellation() {
    let client = Arc::new(unconnected_client(&collection_config().config).await);
    let failure = CmapEvent::ConnectionCheckoutFailed(
        from_document(doc! { "reason": "connectionError" })
            .assured("the driver deserializes a failed checkout event with its reason"),
    );
    let mut context = Context::from_waker(Waker::noop());
    for completion in [Some(checked_out()), Some(failure), None] {
        let waits = FakePooledClientWaits::default();
        let lease = PooledClientLease::new(client.clone(), waits.clone(), ());
        let (finish, checkout_answer) = oneshot::channel();
        {
            let mut command = pin!(checkout_wait::observe(&lease, async {
                checkout_wait::on_event(checkout_started());
                checkout_wait::on_event(
                    checkout_answer
                        .await
                        .assured("the test supplies the answer"),
                );
                pending::<()>().await;
            }));
            assert!(command.as_mut().poll(&mut context).is_pending());
            assert!(command.as_mut().poll(&mut context).is_pending());
            let waiting = waits.observations();
            assert_eq!((waiting.begun, waiting.ended), (1, 0));
            assert!(waiting.waiting_since.is_some());

            if let Some(completion) = completion {
                finish
                    .send(completion)
                    .assured("the command is still alive");
                assert!(command.as_mut().poll(&mut context).is_pending());
                assert_eq!(waits.observations().waiting_since, None);
            }
        }
        let finished = waits.observations();
        assert_eq!((finished.begun, finished.ended), (1, 1));
        assert_eq!(finished.waiting_since, None);
    }
}

#[nervix_primitives::test]
async fn an_emitter_whose_host_leased_no_client_fails_to_open_and_names_the_lease() {
    let opened = <MongoDbCollectionEmitter as nervix_connector::EmitterConnector>::open(
        collection_config(),
        nervix_connector_fake::FakeEmitterHost::default().host(),
    )
    .await;
    let error = match opened {
        Ok(_) => panic!("a pooled emitter writes only through the client its host leased"),
        Err(error) => error,
    };

    // The failure is the host's, not the configuration's, so the host opens the emitter again.
    assert_eq!(
        *error.current_context(),
        EmitterOpenError::Initialize { connector: MONGODB }
    );
    assert_eq!(
        error
            .frames()
            .find_map(|frame| frame.downcast_ref::<nervix_connector::HostServiceError>()),
        Some(&nervix_connector::HostServiceError::PooledClientNotLeased)
    );
}

#[nervix_primitives::test]
async fn an_emitter_uses_the_leased_client_without_reporting_server_selection_as_pool_wait() {
    let config = collection_config();
    let waits = FakePooledClientWaits::default();
    let lease = PooledClientLease::new(
        Arc::new(unconnected_client(&config.config).await),
        waits.clone(),
        (),
    );
    let mut connector = <MongoDbCollectionEmitter as nervix_connector::EmitterConnector>::open(
        config,
        nervix_connector_fake::FakeEmitterHost::default().leasing(lease),
    )
    .await
    .expect("the host leased this connector's client");
    connector.verified = Some(fixture_uuid());
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)])),
        vec![StdArc::new(Int64Array::from(vec![1]))],
    )
    .expect("the test batch matches its schema");
    let target_columns = ["seq".to_string()];
    let selected_rows = [0];

    let outcome = connector
        .publish(MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![nervix_connector::MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch,
                selected_rows: &selected_rows,
                occurred_at: Timestamp::from_unix_nanos(5),
                acknowledgements: None,
            }],
        })
        .await
        .into_parts();

    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .expect("a write no server answers fails as a whole");
    let cause = failure
        .downcast_ref::<MongoRequestFailure>()
        .expect("the leased client's driver failure stays beneath the publish");
    assert_eq!(cause.operation, "insert_many request");
    assert!(
        matches!(
            cause.driver.kind.as_ref(),
            ErrorKind::ServerSelection { .. }
        ),
        "{:?}",
        cause.driver.kind
    );
    let published = waits.observations();
    assert_eq!((published.begun, published.ended), (0, 0));
    assert_eq!(published.waiting_since, None);
}

/// A collection the lookup gives no UUID cannot be written by UUID, so the check refuses it and
/// says why, from the type `listCollections` reports, in the answer shape mongo:8.2 gives.
#[test]
fn a_collection_without_a_uuid_is_refused_with_its_kind() {
    let specification = |kind: &str| -> CollectionSpecification {
        from_document(doc! {
            "name": "readings",
            "type": kind,
            "options": {},
            "info": { "readOnly": kind == "view" },
        })
        .assured("the lookup answer deserializes")
    };
    assert!(unidentified_reason(&specification("timeseries")).starts_with("it is a time-series"));
    assert_eq!(
        unidentified_reason(&specification("view")),
        "it is a view, which takes no writes"
    );
    assert!(unidentified_reason(&specification("collection")).starts_with("MongoDB gave no UUID"));
}

fn fixture_uuid() -> Binary {
    Binary {
        subtype: BinarySubtype::Uuid,
        bytes: vec![7; 16],
    }
}

/// MongoDB refuses every document of a write into a collection dropped or replaced since its
/// UUID was verified. The rows stay unresolved, the write fails naming the missing collection,
/// and the emitter verifies again before its next attempt.
#[test]
fn a_write_refused_for_a_replaced_collection_names_it_and_verifies_again() {
    let rows = [written_row(0), written_row(1)];
    let insert_error: InsertManyError = mongodb::bson::from_document(doc! {
        "writeErrors": [
            { "index": 0, "code": 361, "errmsg": "Collection UUID does not match that specified" },
            { "index": 1, "code": 361, "errmsg": "Collection UUID does not match that specified" },
        ],
    })
    .expect("a server's insert reply deserializes");
    let mut outcome = PerRecordOutcome::empty();

    let recheck = apply_failed_write(
        "insert_many request",
        &rows,
        DriverError::from(ErrorKind::InsertMany(insert_error)),
        &mut outcome,
    );

    assert!(recheck);
    let outcome = outcome.into_parts();
    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let report = outcome
        .infrastructure_error
        .assured("a refusal for the missing collection fails the write");
    assert_eq!(
        report.current_context().outcome(),
        ConnectorOutcome::Misconfiguration
    );
    let missing = report
        .downcast_ref::<MissingExternalEntity>()
        .assured("the failure names the missing collection");
    assert_eq!(missing, &missing_collection(&events_collection()));
    assert_eq!(
        report.downcast_ref::<ExternalErrorCode>(),
        server_code(361).as_ref()
    );
}

/// A bulk write keeps the operations it applied before the collection went away, and fails the
/// rest as the missing collection.
#[test]
fn a_bulk_write_refused_for_a_dropped_collection_keeps_what_it_applied() {
    let rows = [written_row(0), written_row(1)];
    let mut bulk = BulkWriteError::default();
    bulk.write_errors.insert(
        1,
        mongodb::bson::from_document(doc! {
            "code": 361,
            "errmsg": "Collection UUID does not match that specified",
        })
        .expect("a server's bulk write error deserializes"),
    );
    let mut outcome = PerRecordOutcome::empty();

    let recheck = apply_failed_write(
        "bulk_write request",
        &rows,
        DriverError::from(ErrorKind::BulkWrite(bulk)),
        &mut outcome,
    );

    assert!(recheck);
    let outcome = outcome.into_parts();
    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let report = outcome
        .infrastructure_error
        .assured("a refusal for the missing collection fails the write");
    assert!(report.downcast_ref::<MissingExternalEntity>().is_some());
}

#[nervix_primitives::test]
async fn a_write_before_verification_writes_nothing() {
    let config = collection_config();
    let lease = PooledClientLease::new(
        Arc::new(unconnected_client(&config.config).await),
        FakePooledClientWaits::default(),
        (),
    );
    let mut connector = <MongoDbCollectionEmitter as nervix_connector::EmitterConnector>::open(
        config,
        nervix_connector_fake::FakeEmitterHost::default().leasing(lease),
    )
    .await
    .assured("the host leased the fixture's pooled client");
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)])),
        vec![StdArc::new(Int64Array::from(vec![1]))],
    )
    .expect("the test batch matches its schema");
    let target_columns = ["seq".to_string()];
    let selected_rows = [0];

    let outcome = connector
        .publish(MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![nervix_connector::MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch,
                selected_rows: &selected_rows,
                occurred_at: Timestamp::from_unix_nanos(5),
                acknowledgements: None,
            }],
        })
        .await
        .into_parts();

    assert!(outcome.delivered.is_empty());
    let failure = outcome
        .infrastructure_error
        .assured("an unverified collection fails the write");
    assert!(failure.downcast_ref::<MongoRequestFailure>().is_none());
    assert_eq!(
        failure.current_context().outcome(),
        ConnectorOutcome::Transient
    );
}

#[nervix_primitives::test]
async fn a_missing_namespace_invalidates_the_collection_check() {
    let config = collection_config();
    let lease = PooledClientLease::new(
        Arc::new(unconnected_client(&config.config).await),
        FakePooledClientWaits::default(),
        (),
    );
    let mut connector = <MongoDbCollectionEmitter as nervix_connector::EmitterConnector>::open(
        config,
        nervix_connector_fake::FakeEmitterHost::default().leasing(lease),
    )
    .await
    .assured("the host leased the fixture's pooled client");
    connector.verified = Some(fixture_uuid());
    let rows = [written_row(0)];
    let mut outcome = PerRecordOutcome::empty();

    connector.record_write_failure(
        "insert_many request",
        &rows,
        command_error(91),
        &mut outcome,
    );
    assert!(connector.verify_entity().is_none());

    connector.record_write_failure("bulk_write request", &rows, command_error(26), &mut outcome);
    let error = connector
        .verify_entity()
        .assured("the namespace answer makes the next resume check again")
        .await
        .expect_err("the fixture refuses connections");
    assert_eq!(
        error.current_context().outcome(),
        ConnectorOutcome::Transient
    );
    assert!(error.downcast_ref::<MongoRequestFailure>().is_some());
    assert_eq!(connector.verified, None);
}

#[test]
fn a_lookup_distinguishes_a_missing_collection_from_a_refusal_or_outage() {
    let collection = events_collection();
    let name = collection.as_str().to_owned();
    let refused = EntityVerificationError::Refused {
        kind: COLLECTION,
        name: name.clone(),
    };
    for (code, expected) in [
        (
            26,
            EntityVerificationError::Missing(missing_collection(&collection)),
        ),
        (13, refused.clone()),
        (18, refused),
        (
            91,
            EntityVerificationError::Unavailable {
                kind: COLLECTION,
                name,
            },
        ),
    ] {
        let report = MongoRequestFailure::new("collection lookup request", command_error(code))
            .verification_report(&collection);
        assert_eq!(report.current_context(), &expected);
        let cause = report
            .downcast_ref::<MongoRequestFailure>()
            .assured("the verifier retains the driver's typed failure");
        assert_eq!(cause.external_code(), server_code(code));
        assert!(!format!("{report:#}").contains("private MongoDB response detail"));
    }
}
