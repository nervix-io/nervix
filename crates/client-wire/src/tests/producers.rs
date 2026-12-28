//! Client producers: every open, submission and close outcome and every producer event round
//! trips, a submitted batch is carried as the bytes of its frame, and malformed producer frames
//! are refused with the field they break.

use std::num::NonZeroU32;

use bytes::Bytes;
use flatbuffers::{FlatBufferBuilder, UnionWIPOffset, WIPOffset};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckWindow, ClientBatchDefect, ClientOutcomeUncertainty, ClientProcessingFailure,
    ClientProducerAdmission, ClientProducerEndReason, ClientProducerRefusal, ClientRowOutcome,
    ClientRowResult, ClientSubmissionOutcome, ClientSubmissionRefusal, ClientSubmissionRows,
    MAX_CLIENT_ROW_DETAIL_BYTES, SessionFrameBytes,
};
use strum::IntoEnumIterator as _;

use super::{
    fixtures::{
        checked, decode_error, decode_event, finish_raw, finish_reply, limits, name, non_zero,
        raw_client, raw_server, request, round_trip_client, round_trip_reply, settings, size,
    },
    samples::{credit, producer, producer_description, producer_fields},
};
use crate::{
    ClientMessage, ClientRequest, CloseIngestorDisposition, CloseIngestorOutcome,
    CloseIngestorRequest, OpenIngestorDisposition, OpenIngestorOutcome, OpenIngestorRequest,
    ProducerAdmissionChanged, ProducerCreditDisposition, ProducerCreditId, ProducerCreditOutcome,
    ProducerCreditRefusal, ProducerCreditRequest, ProducerEnded, ProducerId, ProducerOpened, Reply,
    ReplyBody, ReplyDelivery, ServerEvent, ServerFrame, ServerMessage, SubmissionOutcome,
    SubmissionRowsAssembly, SubmissionRowsPart, SubmissionRowsParts, SubmitBatchRequest,
    VerifiedFrame, WireDecodeError, WireEncodeError, producer::all_submission_refusals, wire,
};

fn reply(body: ReplyBody) -> Reply {
    Reply {
        request_id: request(7),
        body,
    }
}

#[test]
fn dense_row_results_fit_byte_and_collection_limits_as_separate_frames() {
    let row_count = NonZeroU32::new(7).assured("the batch has seven rows");
    let rows = ClientSubmissionRows {
        row_count,
        incomplete: (0..row_count.get())
            .map(|row| ClientRowOutcome {
                row,
                result: ClientRowResult::Failed {
                    failure: ClientProcessingFailure::Rejected,
                    message: "x".repeat(MAX_CLIENT_ROW_DETAIL_BYTES),
                },
            })
            .collect(),
    };
    let by_bytes = checked(crate::SessionLimitSettings {
        frame_bytes: size(SessionFrameBytes::MINIMUM),
        ..settings()
    });
    let by_collection = checked(crate::SessionLimitSettings {
        collection_entries: size(1),
        ..settings()
    });
    for limits in [by_bytes, by_collection] {
        let parts = SubmissionRowsParts::new(rows.clone(), limits)
            .assured("the ordered result splits")
            .collect::<Vec<_>>();
        assert!(
            parts.len() > 1,
            "all of these entries cannot fit in a single part"
        );
        let mut assembly: Option<SubmissionRowsAssembly> = None;
        for part in parts {
            let reply = reply(ReplyBody::SubmissionRowsPart(Box::new(part)));
            let ReplyDelivery::Frame(frame) =
                reply.encode(&limits).assured("a part fits its own frame")
            else {
                panic!("typed results never require a generic reply transfer");
            };
            assert!(frame.len() <= limits.frame_bytes());
            let verified = frame.verify(&limits).assured("an encoded part verifies");
            let ServerMessage::Reply(Reply {
                body: ReplyBody::SubmissionRowsPart(part),
                ..
            }) = ServerMessage::decode(&verified).assured("a verified row part decodes")
            else {
                panic!("the part is a typed submission reply");
            };
            assert!(part.incomplete.len() <= limits.collection_entries());
            if let Some(assembly) = &mut assembly {
                assert!(
                    !assembly.is_complete(),
                    "a missing part cannot imply completion"
                );
                assembly
                    .append(*part)
                    .assured("the next contiguous part is accepted");
            } else {
                assembly = Some(
                    SubmissionRowsAssembly::start(*part, row_count)
                        .assured("the first part is accepted"),
                );
            }
        }
        assert_eq!(
            assembly.and_then(SubmissionRowsAssembly::finish),
            Some(rows.clone())
        );
    }
}

#[test]
fn row_assembly_rejects_gaps_duplicate_indices_and_counts_above_the_grant() {
    let three = NonZeroU32::new(3).assured("the batch has three rows");
    let two = NonZeroU32::new(2).assured("two rows did not complete");
    let part = |offset, row| SubmissionRowsPart {
        row_count: three,
        total_results: two,
        offset,
        incomplete: vec![ClientRowOutcome {
            row,
            result: ClientRowResult::Interrupted,
        }],
    };
    assert!(SubmissionRowsAssembly::start(part(0, 0), two).is_err());
    assert!(SubmissionRowsAssembly::start(part(1, 2), three).is_err());
    let mut assembly =
        SubmissionRowsAssembly::start(part(0, 0), three).assured("the sequence begins at zero");
    assert!(assembly.append(part(1, 0)).is_err());
    assert!(assembly.append(part(0, 2)).is_err());
    assert!(assembly.append(part(1, 3)).is_err());
    assert!(!assembly.is_complete());
    assembly
        .append(part(1, 2))
        .assured("invalid parts changed nothing");
    assert!(assembly.finish().is_some());
}

#[test]
fn a_row_part_with_duplicate_indices_decodes_as_a_typed_wire_error() {
    let mut builder = FlatBufferBuilder::new();
    let message = builder.create_string("");
    let entry = wire::SubmissionRowOutcome::create(
        &mut builder,
        &wire::SubmissionRowOutcomeArgs {
            row: 0,
            result: Some(wire::SubmissionRowResult::Interrupted),
            message: Some(message),
            retry_after_nanos: None,
        },
    );
    let incomplete = builder.create_vector(&[entry, entry]);
    let part = wire::SubmissionRowsPart::create(
        &mut builder,
        &wire::SubmissionRowsPartArgs {
            row_count: 2,
            total_results: 2,
            offset: 0,
            incomplete: Some(incomplete),
        },
    );
    let frame = raw_server(finish_reply(
        builder,
        wire::ReplyBody::SubmissionRowsPart,
        part.as_union_value(),
    ));
    assert!(matches!(
        decode_error(ServerMessage::decode(&frame)),
        WireDecodeError::InvalidValue {
            field: "SubmissionRowsPart.incomplete",
            ..
        }
    ));
}

#[test]
fn throttled_and_not_taken_row_results_round_trip_and_refuse_invalid_combinations() {
    let row_count = NonZeroU32::new(6).assured("six rows");
    let rows = ClientSubmissionRows {
        row_count,
        incomplete: vec![
            ClientRowOutcome {
                row: 1,
                result: ClientRowResult::Throttled {
                    retry_after: nervix_models::DurationValue::from_nanoseconds(0),
                },
            },
            ClientRowOutcome {
                row: 2,
                result: ClientRowResult::Throttled {
                    retry_after: nervix_models::DurationValue::from_nanoseconds(250_000_000),
                },
            },
            ClientRowOutcome {
                row: 4,
                result: ClientRowResult::NotTaken,
            },
            ClientRowOutcome {
                row: 5,
                result: ClientRowResult::NotTaken,
            },
        ],
    };
    let parts = SubmissionRowsParts::new(rows.clone(), limits())
        .assured("throttled and not-taken rows split cleanly")
        .collect::<Vec<_>>();
    let mut assembly: Option<SubmissionRowsAssembly> = None;
    for part in parts {
        let ReplyDelivery::Frame(frame) = reply(ReplyBody::SubmissionRowsPart(Box::new(part)))
            .encode(&limits())
            .assured("part encodes")
        else {
            panic!("row part fits one frame");
        };
        let verified = frame.verify(&limits()).assured("frame verifies");
        let ServerMessage::Reply(Reply {
            body: ReplyBody::SubmissionRowsPart(decoded),
            ..
        }) = ServerMessage::decode(&verified).assured("frame decodes")
        else {
            panic!("expected SubmissionRowsPart");
        };
        match &mut assembly {
            None => {
                assembly = Some(
                    SubmissionRowsAssembly::start(*decoded, row_count)
                        .assured("first part starts assembly"),
                );
            }
            Some(assembly) => assembly.append(*decoded).assured("next part appends"),
        }
    }
    assert_eq!(
        assembly.and_then(SubmissionRowsAssembly::finish),
        Some(rows)
    );

    // Malformed: Throttled without retry_after_nanos, with negative retry_after_nanos, or with a
    // non-empty message; NotTaken with a message or with retry_after_nanos; Rejected with
    // retry_after_nanos.
    for (result, msg, retry_after_nanos, expected_field) in [
        (
            wire::SubmissionRowResult::Throttled,
            "",
            None,
            "SubmissionRowOutcome.retry_after_nanos",
        ),
        (
            wire::SubmissionRowResult::Throttled,
            "",
            Some(-1),
            "SubmissionRowOutcome.retry_after_nanos",
        ),
        (
            wire::SubmissionRowResult::Throttled,
            "unexpected",
            Some(10),
            "SubmissionRowOutcome.message",
        ),
        (
            wire::SubmissionRowResult::NotTaken,
            "unexpected",
            None,
            "SubmissionRowOutcome.message",
        ),
        (
            wire::SubmissionRowResult::NotTaken,
            "",
            Some(10),
            "SubmissionRowOutcome.retry_after_nanos",
        ),
        (
            wire::SubmissionRowResult::Rejected,
            "bad",
            Some(10),
            "SubmissionRowOutcome.retry_after_nanos",
        ),
    ] {
        let mut builder = FlatBufferBuilder::new();
        let message = builder.create_string(msg);
        let entry = wire::SubmissionRowOutcome::create(
            &mut builder,
            &wire::SubmissionRowOutcomeArgs {
                row: 0,
                result: Some(result),
                message: Some(message),
                retry_after_nanos,
            },
        );
        let incomplete = builder.create_vector(&[entry]);
        let part = wire::SubmissionRowsPart::create(
            &mut builder,
            &wire::SubmissionRowsPartArgs {
                row_count: 1,
                total_results: 1,
                offset: 0,
                incomplete: Some(incomplete),
            },
        );
        let frame = raw_server(finish_reply(
            builder,
            wire::ReplyBody::SubmissionRowsPart,
            part.as_union_value(),
        ));
        assert!(
            matches!(
                decode_error(ServerMessage::decode(&frame)),
                WireDecodeError::InvalidValue { field, .. } if field == expected_field
            ),
            "expected InvalidValue on {expected_field} for ({result:?}, {msg:?}, \
             {retry_after_nanos:?})"
        );
    }
}

fn opened(window: AckWindow) -> ProducerOpened {
    ProducerOpened {
        domain: name("tenant"),
        ingestor: name("orders_in"),
        description: producer_description(window),
    }
}

#[test]
fn an_opened_producer_round_trips_under_either_window() {
    for window in [
        AckWindow::Sequential,
        AckWindow::Parallel {
            max: non_zero(u64::MAX),
        },
    ] {
        let original = reply(ReplyBody::OpenIngestor(OpenIngestorOutcome {
            disposition: OpenIngestorDisposition::Opened(Box::new(opened(window))),
            message: "producer attached to ingestor 'orders_in'".to_string(),
        }));
        assert_eq!(round_trip_reply(&original), original);
    }
}

#[test]
fn every_open_refusal_round_trips() {
    for refusal in ClientProducerRefusal::iter() {
        for &recovery in crate::refused_open::ALL_REFUSAL_RECOVERIES {
            let original = reply(ReplyBody::OpenIngestor(OpenIngestorOutcome {
                disposition: OpenIngestorDisposition::Refused { refusal, recovery },
                message: refusal.as_ref().to_string(),
            }));
            assert_eq!(round_trip_reply(&original), original);
        }
    }
}

#[test]
fn every_submission_outcome_round_trips() {
    let mut outcomes = vec![ClientSubmissionOutcome::Completed];
    for refusal in all_submission_refusals() {
        outcomes.push(ClientSubmissionOutcome::NotAdmitted(refusal));
    }
    for cause in ClientOutcomeUncertainty::iter() {
        outcomes.push(ClientSubmissionOutcome::OutcomeUnknown(cause));
    }
    for outcome in outcomes {
        let original = reply(ReplyBody::Submission(SubmissionOutcome {
            outcome,
            message: String::new(),
        }));
        assert_eq!(round_trip_reply(&original), original);
    }
}

#[test]
fn a_completed_submission_requires_its_empty_disposition_table() {
    let mut builder = FlatBufferBuilder::new();
    let message = builder.create_string("");
    let table = builder.start_table();
    builder.push_slot(
        wire::SubmissionOutcome::VT_DISPOSITION_TYPE,
        wire::SubmissionDisposition::SubmissionCompleted,
        wire::SubmissionDisposition::NONE,
    );
    builder.push_slot_always(wire::SubmissionOutcome::VT_MESSAGE, message);
    let outcome = builder.end_table(table);
    let bytes = finish_reply(
        builder,
        wire::ReplyBody::SubmissionOutcome,
        outcome.as_union_value(),
    );
    assert!(matches!(
        VerifiedFrame::<ServerFrame>::verify(bytes, &limits()),
        Err(report)
            if matches!(
                report.current_context(),
                crate::FrameError::Invalid {
                    violation: crate::FrameViolation::InconsistentUnion { field },
                    ..
                } if field == "disposition_type"
            )
    ));
}

#[test]
fn every_refusal_and_every_defect_has_its_own_schema_value() {
    let refusals = all_submission_refusals();
    assert_eq!(
        refusals.len(),
        wire::SubmissionRefusal::ENUM_VALUES.len(),
        "each schema value names one refusal"
    );
    for defect in ClientBatchDefect::iter() {
        assert!(
            refusals.contains(&ClientSubmissionRefusal::InvalidBatch(defect)),
            "{defect:?} has a schema value"
        );
    }
    for refusal in [
        ClientSubmissionRefusal::Suspended,
        ClientSubmissionRefusal::Busy,
        ClientSubmissionRefusal::Draining,
        ClientSubmissionRefusal::ProducerEnded,
        ClientSubmissionRefusal::CreditExceeded,
    ] {
        assert!(
            refusals.contains(&refusal),
            "{refusal:?} has a schema value"
        );
    }
}

#[test]
fn every_close_disposition_round_trips() {
    for disposition in [
        CloseIngestorDisposition::Closed,
        CloseIngestorDisposition::NotOpen,
    ] {
        let original = reply(ReplyBody::CloseIngestor(CloseIngestorOutcome {
            disposition,
            message: "closed".to_string(),
        }));
        assert_eq!(round_trip_reply(&original), original);
    }
}

#[test]
fn a_credit_request_and_every_credit_disposition_round_trip() {
    let asked = ClientMessage {
        request_id: request(23),
        request: ClientRequest::ProducerCredit(ProducerCreditRequest {
            producer: producer(),
            bytes: non_zero(4096),
        }),
        progress: None,
    };
    assert_eq!(round_trip_client(&asked), asked);
    for (disposition, message) in [
        (ProducerCreditDisposition::Granted, ""),
        (
            ProducerCreditDisposition::NotGranted(ProducerCreditRefusal::ProducerEnded),
            "producer 19 takes no more batches",
        ),
        (
            ProducerCreditDisposition::NotGranted(ProducerCreditRefusal::BatchTooLarge),
            "a batch of producer 19 carries at most 4096 bytes",
        ),
    ] {
        let original = reply(ReplyBody::ProducerCredit(ProducerCreditOutcome {
            disposition,
            message: message.to_string(),
        }));
        assert_eq!(round_trip_reply(&original), original);
    }
}

#[test]
fn a_credit_request_for_no_bytes_and_a_batch_naming_no_credit_are_refused() {
    let mut builder = FlatBufferBuilder::new();
    let asked = wire::ProducerCreditRequest::create(
        &mut builder,
        &wire::ProducerCreditRequestArgs {
            producer: 3,
            bytes: 0,
        },
    );
    let frame = raw_client(client_frame(
        builder,
        wire::ClientRequest::ProducerCreditRequest,
        asked.as_union_value(),
    ));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::ZeroValue {
            field: "ProducerCreditRequest.bytes",
        }
    );

    let mut builder = FlatBufferBuilder::new();
    let batch = builder.create_vector::<u8>(b"ARROW-IPC-BODY");
    let submit = wire::SubmitBatchRequest::create(
        &mut builder,
        &wire::SubmitBatchRequestArgs {
            producer: 3,
            credit: 0,
            batch: Some(batch),
        },
    );
    let frame = raw_client(client_frame(
        builder,
        wire::ClientRequest::SubmitBatchRequest,
        submit.as_union_value(),
    ));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::ZeroValue {
            field: "SubmitBatchRequest.credit",
        }
    );
}

#[test]
fn producer_events_round_trip_and_name_no_request() {
    for admission in ClientProducerAdmission::iter() {
        let changed = ProducerAdmissionChanged {
            producer: producer(),
            admission,
        };
        let frame = changed
            .encode(&limits())
            .assured("an admission frame fits the default limits");
        let ServerEvent::ProducerAdmissionChanged(decoded) = decode_event(frame) else {
            panic!("an admission frame decodes as an admission change");
        };
        assert_eq!(decoded, changed);
    }
    for reason in ClientProducerEndReason::iter() {
        let ended = ProducerEnded {
            producer: producer(),
            reason,
            message: reason.as_ref().to_string(),
        };
        let frame = ended
            .encode(&limits())
            .assured("an end frame fits the default limits");
        let verified = VerifiedFrame::<ServerFrame>::verify(frame.into_bytes(), &limits())
            .assured("an encoded frame verifies");
        assert_eq!(verified.request_id(), None);
        let ServerMessage::Event(ServerEvent::ProducerEnded(decoded)) =
            ServerMessage::decode(&verified).assured("an end frame decodes")
        else {
            panic!("an end frame decodes as a producer end");
        };
        assert_eq!(decoded, ended);
    }
}

#[test]
fn a_submitted_batch_is_read_as_a_window_onto_its_frame() {
    let batch = Bytes::from(vec![0xA7; 4096]);
    let message = ClientMessage {
        request_id: request(20),
        request: ClientRequest::SubmitBatch(SubmitBatchRequest {
            producer: producer(),
            credit: credit(),
            batch: batch.clone(),
        }),
        progress: None,
    };
    let frame = message
        .encode(&limits())
        .assured("a small batch fits a frame");
    let frame = VerifiedFrame::verify(frame.into_bytes(), &limits()).assured("the frame verifies");
    let decoded = ClientMessage::decode(&frame).assured("the frame decodes");
    let ClientRequest::SubmitBatch(submit) = &decoded.request else {
        panic!("a submission decodes as a submission");
    };
    assert_eq!(submit.batch, batch);
    let frame_range = frame.bytes().as_ptr_range();
    let batch_range = submit.batch.as_ptr_range();
    assert!(
        frame_range.start <= batch_range.start && batch_range.end <= frame_range.end,
        "the batch shares the frame's bytes instead of copying them"
    );
    assert_eq!(round_trip_client(&decoded), decoded);
}

#[test]
fn the_largest_submitted_batch_fits_a_frame_and_one_byte_more_does_not() {
    let limits = limits();
    let largest = limits.max_submitted_batch_bytes();
    let submit = |bytes: usize| ClientMessage {
        request_id: request(u64::MAX),
        request: ClientRequest::SubmitBatch(SubmitBatchRequest {
            producer: ProducerId::opened_by(request(u64::MAX)),
            credit: ProducerCreditId::requested_by(request(u64::MAX)),
            batch: Bytes::from(vec![0x5A; bytes]),
        }),
        progress: None,
    };
    let frame = submit(largest)
        .encode(&limits)
        .assured("the largest batch the envelope leaves room for fits a frame");
    assert!(frame.len() <= limits.frame_bytes());
    let error = submit(limits.frame_bytes())
        .encode(&limits)
        .expect_err("a batch as large as the frame cannot fit beside its envelope");
    assert!(matches!(
        error.current_context(),
        WireEncodeError::FrameTooLarge { .. }
    ));
}

#[test]
fn empty_batches_and_empty_expected_schemas_are_refused_both_ways() {
    let empty_batch = ClientMessage {
        request_id: request(1),
        request: ClientRequest::SubmitBatch(SubmitBatchRequest {
            producer: producer(),
            credit: credit(),
            batch: Bytes::new(),
        }),
        progress: None,
    };
    assert!(matches!(
        empty_batch
            .encode(&limits())
            .expect_err("an empty batch is refused")
            .current_context(),
        WireEncodeError::EmptyCollection {
            field: "SubmitBatchRequest.batch"
        }
    ));
    let empty_schema = ClientMessage {
        request_id: request(1),
        request: ClientRequest::OpenIngestor(OpenIngestorRequest {
            domain: name("tenant"),
            ingestor: name("orders_in"),
            expected_fields: Vec::new(),
            limits: nervix_models::ClientProducerLimits {
                batches: NonZeroU32::MIN,
                bytes: non_zero(1),
            },
        }),
        progress: None,
    };
    assert!(matches!(
        empty_schema
            .encode(&limits())
            .expect_err("an empty expected schema is refused")
            .current_context(),
        WireEncodeError::EmptyCollection {
            field: "OpenIngestorRequest.expected_fields"
        }
    ));

    let mut builder = FlatBufferBuilder::new();
    let batch = builder.create_vector::<u8>(&[]);
    let submit = wire::SubmitBatchRequest::create(
        &mut builder,
        &wire::SubmitBatchRequestArgs {
            producer: 3,
            credit: 4,
            batch: Some(batch),
        },
    );
    let frame = raw_client(client_frame(
        builder,
        wire::ClientRequest::SubmitBatchRequest,
        submit.as_union_value(),
    ));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::EmptyCollection {
            field: "SubmitBatchRequest.batch",
        }
    );
}

/// Finishes a hand-built client frame for request 11.
fn client_frame<'fbb>(
    mut builder: FlatBufferBuilder<'fbb>,
    request_type: wire::ClientRequest,
    request_value: WIPOffset<UnionWIPOffset>,
) -> Bytes {
    let root = wire::ClientMessage::create(
        &mut builder,
        &wire::ClientMessageArgs {
            request_id: 11,
            request_type,
            request: Some(request_value),
            progress_interval_ms: None,
        },
    );
    finish_raw(builder, root, "NXCM")
}

/// A hand-built open request with the given limits.
fn open_frame(batches: u32, bytes: u64) -> Bytes {
    let mut builder = FlatBufferBuilder::new();
    let domain = builder.create_string("tenant");
    let ingestor = builder.create_string("orders_in");
    let field_name = builder.create_string("order_id");
    let scalar = wire::ScalarFieldType::create(
        &mut builder,
        &wire::ScalarFieldTypeArgs {
            scalar: Some(wire::ScalarType::U64),
        },
    );
    let field_type = wire::FieldType::create(
        &mut builder,
        &wire::FieldTypeArgs {
            shape_type: wire::FieldTypeShape::ScalarFieldType,
            shape: Some(scalar.as_union_value()),
        },
    );
    let field = wire::RowField::create(
        &mut builder,
        &wire::RowFieldArgs {
            name: Some(field_name),
            field_type: Some(field_type),
            nullable: false,
            sensitive: false,
        },
    );
    let fields = builder.create_vector(&[field]);
    let open = wire::OpenIngestorRequest::create(
        &mut builder,
        &wire::OpenIngestorRequestArgs {
            domain: Some(domain),
            ingestor: Some(ingestor),
            expected_fields: Some(fields),
            max_outstanding_batches: batches,
            max_outstanding_bytes: bytes,
        },
    );
    client_frame(
        builder,
        wire::ClientRequest::OpenIngestorRequest,
        open.as_union_value(),
    )
}

#[test]
fn zero_limits_are_refused_and_positive_ones_are_left_to_the_server() {
    let frame = raw_client(open_frame(0, 1));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::ZeroValue {
            field: "OpenIngestorRequest.max_outstanding_batches",
        }
    );
    let frame = raw_client(open_frame(1, 0));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::ZeroValue {
            field: "OpenIngestorRequest.max_outstanding_bytes",
        }
    );
    // Limits above what one producer may ask for decode: the server answers them with a typed
    // refusal rather than a malformed-request rejection.
    let frame = raw_client(open_frame(u32::MAX, u64::MAX));
    let decoded = ClientMessage::decode(&frame).assured("positive limits decode");
    let ClientRequest::OpenIngestor(open) = decoded.request else {
        panic!("an open request decodes as an open");
    };
    assert!(!open.limits.is_within_bounds());
    assert_eq!(open.expected_fields, producer_fields()[..1].to_vec());
}

#[test]
fn a_producer_identity_must_not_be_zero() {
    let mut builder = FlatBufferBuilder::new();
    let close = wire::CloseIngestorRequest::create(
        &mut builder,
        &wire::CloseIngestorRequestArgs { producer: 0 },
    );
    let frame = raw_client(client_frame(
        builder,
        wire::ClientRequest::CloseIngestorRequest,
        close.as_union_value(),
    ));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::ZeroValue {
            field: "CloseIngestorRequest.producer",
        }
    );
    let closed = ClientMessage {
        request_id: request(1),
        request: ClientRequest::CloseIngestor(CloseIngestorRequest {
            producer: producer(),
        }),
        progress: None,
    };
    assert_eq!(round_trip_client(&closed), closed);
}

/// What one malformed opened reply sets in place of the valid sample value.
#[derive(Clone, Copy)]
enum OpenedDefect {
    ShortAttachment,
    ZeroTimeout,
    ShorterMaximumBackoff,
    BatchAboveGrant,
    MissingAdmission,
    ZeroParallelWindow,
}

/// A hand-built opened reply that breaks one rule.
fn opened_frame(defect: OpenedDefect) -> Bytes {
    let mut builder = FlatBufferBuilder::new();
    let domain = builder.create_string("tenant");
    let ingestor = builder.create_string("orders_in");
    let field_name = builder.create_string("order_id");
    let scalar = wire::ScalarFieldType::create(
        &mut builder,
        &wire::ScalarFieldTypeArgs {
            scalar: Some(wire::ScalarType::U64),
        },
    );
    let field_type = wire::FieldType::create(
        &mut builder,
        &wire::FieldTypeArgs {
            shape_type: wire::FieldTypeShape::ScalarFieldType,
            shape: Some(scalar.as_union_value()),
        },
    );
    let field = wire::RowField::create(
        &mut builder,
        &wire::RowFieldArgs {
            name: Some(field_name),
            field_type: Some(field_type),
            nullable: false,
            sensitive: false,
        },
    );
    let fields = builder.create_vector(&[field]);
    let digest = builder.create_vector(&[0x11_u8; 32]);
    let contract = wire::Fingerprint::create(
        &mut builder,
        &wire::FingerprintArgs {
            bytes: Some(digest),
        },
    );
    let attachment_bytes: &[u8] = match defect {
        OpenedDefect::ShortAttachment => &[0x22; 15],
        _ => &[0x22; 16],
    };
    let attachment = builder.create_vector(attachment_bytes);
    let window_max = match defect {
        OpenedDefect::ZeroParallelWindow => 0,
        _ => 4,
    };
    let window = wire::ParallelProducerWindow::create(
        &mut builder,
        &wire::ParallelProducerWindowArgs { max: window_max },
    );
    let ack_timeout_nanos = match defect {
        OpenedDefect::ZeroTimeout => 0,
        _ => 30_000_000_000,
    };
    let retry_max_backoff_nanos = match defect {
        OpenedDefect::ShorterMaximumBackoff => 50_000_000,
        _ => 5_000_000_000,
    };
    let max_batch_bytes = match defect {
        OpenedDefect::BatchAboveGrant => 2048,
        _ => 1024,
    };
    let admission = match defect {
        OpenedDefect::MissingAdmission => None,
        _ => Some(wire::ProducerAdmission::Open),
    };
    let opened = wire::ProducerOpened::create(
        &mut builder,
        &wire::ProducerOpenedArgs {
            domain: Some(domain),
            ingestor: Some(ingestor),
            fields: Some(fields),
            generation: 3,
            contract: Some(contract),
            attachment: Some(attachment),
            window_type: wire::ProducerWindow::ParallelProducerWindow,
            window: Some(window.as_union_value()),
            ack_timeout_nanos,
            retry_backoff_nanos: 100_000_000,
            retry_max_backoff_nanos,
            granted_batches: 4,
            granted_bytes: 1024,
            max_batch_bytes,
            max_batch_rows: 65_536,
            admission,
        },
    );
    let message = builder.create_string("opened");
    let outcome = wire::OpenIngestorOutcome::create(
        &mut builder,
        &wire::OpenIngestorOutcomeArgs {
            disposition_type: wire::OpenIngestorDisposition::ProducerOpened,
            disposition: Some(opened.as_union_value()),
            message: Some(message),
        },
    );
    finish_reply(
        builder,
        wire::ReplyBody::OpenIngestorOutcome,
        outcome.as_union_value(),
    )
}

#[test]
fn a_malformed_opened_reply_is_refused_with_the_field_it_breaks() {
    let cases = [
        (
            OpenedDefect::ShortAttachment,
            WireDecodeError::InvalidValue {
                field: "ProducerOpened.attachment",
                kind: "16-byte attachment identity",
            },
        ),
        (
            OpenedDefect::ZeroTimeout,
            WireDecodeError::ZeroValue {
                field: "ProducerOpened.ack_timeout_nanos",
            },
        ),
        (
            OpenedDefect::ShorterMaximumBackoff,
            WireDecodeError::InvalidValue {
                field: "ProducerOpened.retry_max_backoff_nanos",
                kind: "longest backoff no shorter than the first",
            },
        ),
        (
            OpenedDefect::BatchAboveGrant,
            WireDecodeError::InvalidValue {
                field: "ProducerOpened.max_batch_bytes",
                kind: "batch size within the granted bytes",
            },
        ),
        (
            OpenedDefect::MissingAdmission,
            WireDecodeError::MissingField {
                field: "ProducerOpened.admission",
            },
        ),
        (
            OpenedDefect::ZeroParallelWindow,
            WireDecodeError::ZeroValue {
                field: "ParallelProducerWindow.max",
            },
        ),
    ];
    for (defect, expected) in cases {
        let frame = raw_server(opened_frame(defect));
        assert_eq!(decode_error(ServerMessage::decode(&frame)), expected);
    }
}

#[test]
fn an_undeclared_submission_refusal_is_refused() {
    let mut builder = FlatBufferBuilder::new();
    let not_admitted = wire::SubmissionNotAdmitted::create(
        &mut builder,
        &wire::SubmissionNotAdmittedArgs {
            refusal: Some(wire::SubmissionRefusal(
                wire::SubmissionRefusal::ENUM_MAX
                    .checked_add(1)
                    .assured("the schema leaves bytes undeclared"),
            )),
        },
    );
    let message = builder.create_string("");
    let outcome = wire::SubmissionOutcome::create(
        &mut builder,
        &wire::SubmissionOutcomeArgs {
            disposition_type: wire::SubmissionDisposition::SubmissionNotAdmitted,
            disposition: Some(not_admitted.as_union_value()),
            message: Some(message),
        },
    );
    let frame = raw_server(finish_reply(
        builder,
        wire::ReplyBody::SubmissionOutcome,
        outcome.as_union_value(),
    ));
    assert_eq!(
        decode_error(ServerMessage::decode(&frame)),
        WireDecodeError::UnknownEnumValue {
            field: "SubmissionNotAdmitted.refusal",
            value: wire::SubmissionRefusal::ENUM_MAX + 1,
        }
    );
}
