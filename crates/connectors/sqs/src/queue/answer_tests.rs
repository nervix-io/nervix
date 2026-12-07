//! Owner checks for the one reading of what the queue service answered.
//!
//! Layer: test harness.
//! - **Owns.** Evidence that a request's error and a batch entry's failure are read alike, that the
//!   outcomes the SQS entities declare classify them, and that the service's message is never
//!   printed.
//! - **Depends on.** The SQS answer, the SDK's error metadata and batch entries, and the SQS
//!   vocabulary's declared outcomes.
//! - **Must not know.** Requests, records, or the host.

use aws_sdk_sqs::{
    error::ErrorMetadata, operation::send_message::SendMessageError, types::BatchResultErrorEntry,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{EntityVerificationError, MissingExternalEntity};
use nervix_models::{
    ConnectorOutcome, ExternalOutcomeDeclaration, ExternalResponseCode, IngestorDeclaration as _,
    SQS_EMITTER_OUTCOMES, SqsQueueIngestor,
};

use super::*;

/// The outcomes the SQS ingestor declares.
const INGESTOR_OUTCOMES: &[ExternalOutcomeDeclaration] = SqsQueueIngestor::EXTERNAL_OUTCOMES;

/// A request the service refused with `code` and `message`, naming `fault` in the query-compatible
/// header when it is present.
fn request_answer(code: &str, message: Option<&str>, fault: Option<&str>) -> Option<SqsAnswer> {
    let mut metadata = ErrorMetadata::builder().code(code);
    if let Some(message) = message {
        metadata = metadata.message(message);
    }
    if let Some(fault) = fault {
        metadata = metadata.custom("type", fault);
    }
    let error = SendMessageError::generic(metadata.build());
    SqsAnswer::of_request(SqsRequest::Send, &error)
}

/// A batch entry the service refused with `code` and `message`, by the sender's fault or its own.
fn entry_answer(code: &str, message: Option<&str>, sender_fault: bool) -> Option<SqsAnswer> {
    let mut entry = BatchResultErrorEntry::builder()
        .id("m0")
        .sender_fault(sender_fault)
        .code(code);
    if let Some(message) = message {
        entry = entry.message(message);
    }
    let entry = entry
        .build()
        .assured("the entry sets its id, fault and code, every field it requires");
    SqsAnswer::of_entry(SqsRequest::SendBatch, &entry)
}

/// The outcome `declared` gives an answer of `code` and `message`, which must be the same whether
/// the service refused a whole request or one entry of a batch with it.
fn outcome_of_both_shapes(
    declared: &[ExternalOutcomeDeclaration],
    code: &str,
    message: Option<&str>,
) -> ConnectorOutcome {
    let request = request_answer(code, message, None).verified("every case names a code");
    let entry = entry_answer(code, message, true).verified("every case names a code");
    let outcome = request.outcome(declared);
    assert_eq!(
        entry.outcome(declared),
        outcome,
        "{code} {message:?} is read alike as a request's answer and as an entry's"
    );
    outcome
}

#[test]
fn a_request_answer_keeps_its_code_and_message_and_is_the_services_fault_only_where_it_says_so() {
    let answer = request_answer("AccessDenied", Some("not authorized"), None)
        .verified("the answer names a code");
    assert_eq!(answer.external_code().as_str(), "AccessDenied");
    assert_eq!(answer.message.as_deref(), Some("not authorized"));
    assert_eq!(answer.fault, SqsFault::Sender);

    let sender = request_answer("AccessDenied", None, Some("Sender")).verified("a code");
    assert_eq!(sender.fault, SqsFault::Sender);
    let service = request_answer("InternalFailure", None, Some("Receiver")).verified("a code");
    assert_eq!(service.fault, SqsFault::Service);

    let unnamed = SendMessageError::generic(ErrorMetadata::builder().build());
    assert_eq!(SqsAnswer::of_request(SqsRequest::Send, &unnamed), None);
}

#[test]
fn an_entry_answer_keeps_its_code_message_and_fault() {
    let refused = entry_answer("InvalidMessageContents", Some("bad"), true).verified("a code");
    assert_eq!(refused.external_code().as_str(), "InvalidMessageContents");
    assert_eq!(refused.message.as_deref(), Some("bad"));
    assert_eq!(refused.fault, SqsFault::Sender);
    let failed = entry_answer("InternalError", None, false).verified("a code");
    assert_eq!(failed.fault, SqsFault::Service);
    assert_eq!(
        entry_answer("", None, true),
        None,
        "an empty code names nothing"
    );
}

#[test]
fn the_emitter_table_classifies_each_answer_alike_for_a_request_and_a_batch_entry() {
    let cases = [
        (
            "InvalidMessageContents",
            None,
            ConnectorOutcome::RecordRejection,
        ),
        ("MessageTooLong", None, ConnectorOutcome::RecordRejection),
        (
            "InvalidParameterValue",
            Some("One or more parameters are invalid. Reason: the message body is not accepted."),
            ConnectorOutcome::RecordRejection,
        ),
        (
            "InvalidParameterValue",
            Some("Message Attribute 'tenant' must contain a non-empty value."),
            ConnectorOutcome::RecordRejection,
        ),
        (
            "InvalidParameterValue",
            Some("Value x for parameter MessageGroupId is invalid."),
            ConnectorOutcome::RecordRejection,
        ),
        (
            "InvalidParameterValue",
            Some("The message group id is too long."),
            ConnectorOutcome::RecordRejection,
        ),
        // A deduplication refusal concerns the queue's deduplication, never one message, even where
        // its text also names the message body.
        (
            "InvalidParameterValue",
            Some(
                "The queue should either have ContentBasedDeduplication enabled or \
                 MessageDeduplicationId provided explicitly",
            ),
            ConnectorOutcome::Transient,
        ),
        (
            "InvalidParameterValue",
            Some("Value x for parameter MessageDeduplicationId names the message body."),
            ConnectorOutcome::Transient,
        ),
        (
            "InvalidParameterValue",
            Some(
                "The request includes parameter DelaySeconds that is not valid for this queue type",
            ),
            ConnectorOutcome::Transient,
        ),
        ("InvalidParameterValue", None, ConnectorOutcome::Transient),
        ("AccessDenied", None, ConnectorOutcome::Misconfiguration),
        (
            "AccessDeniedException",
            None,
            ConnectorOutcome::Misconfiguration,
        ),
        (
            "AWS.SimpleQueueService.NonExistentQueue",
            Some("The specified queue does not exist."),
            ConnectorOutcome::Misconfiguration,
        ),
        (
            "QueueDoesNotExist",
            None,
            ConnectorOutcome::Misconfiguration,
        ),
        ("RequestThrottled", None, ConnectorOutcome::Transient),
        ("KMS.ThrottlingException", None, ConnectorOutcome::Transient),
        ("InternalFailure", None, ConnectorOutcome::Transient),
    ];
    for (code, message, expected) in cases {
        assert_eq!(
            outcome_of_both_shapes(SQS_EMITTER_OUTCOMES, code, message),
            expected,
            "{code} {message:?}"
        );
    }
}

#[test]
fn a_refusal_the_service_puts_down_to_its_own_side_is_transient_whatever_its_code() {
    let entry = entry_answer("InvalidMessageContents", None, false).verified("a code");
    assert_eq!(
        entry.outcome(SQS_EMITTER_OUTCOMES),
        ConnectorOutcome::Transient
    );
    let request = request_answer("AccessDenied", None, Some("Receiver")).verified("a code");
    assert_eq!(
        request.outcome(SQS_EMITTER_OUTCOMES),
        ConnectorOutcome::Transient
    );
    assert_eq!(
        request.outcome(INGESTOR_OUTCOMES),
        ConnectorOutcome::Transient
    );
}

#[test]
fn encryption_key_and_credential_refusals_use_the_same_outcome_for_requests_and_entries() {
    for declared in [SQS_EMITTER_OUTCOMES, INGESTOR_OUTCOMES] {
        for code in [
            "KMS.AccessDeniedException",
            "KmsAccessDenied",
            "InvalidClientTokenId",
            "ExpiredToken",
        ] {
            assert_eq!(
                outcome_of_both_shapes(declared, code, None),
                ConnectorOutcome::Misconfiguration,
                "{code}"
            );
        }
        for code in [
            "KMS.InvalidStateException",
            "KmsInvalidState",
            "RequestExpired",
        ] {
            assert_eq!(
                outcome_of_both_shapes(declared, code, None),
                ConnectorOutcome::Transient,
                "{code}"
            );
        }
    }
}

#[test]
fn the_ingestor_table_names_a_denied_access_and_a_missing_queue_and_rejects_no_message() {
    let cases = [
        ("AccessDenied", ConnectorOutcome::Misconfiguration),
        ("AccessDeniedException", ConnectorOutcome::Misconfiguration),
        (
            "AWS.SimpleQueueService.NonExistentQueue",
            ConnectorOutcome::Misconfiguration,
        ),
        ("QueueDoesNotExist", ConnectorOutcome::Misconfiguration),
        ("OverLimit", ConnectorOutcome::Transient),
        ("RequestThrottled", ConnectorOutcome::Transient),
        ("InvalidMessageContents", ConnectorOutcome::Transient),
        ("ReceiptHandleIsInvalid", ConnectorOutcome::Transient),
    ];
    for (code, expected) in cases {
        assert_eq!(
            outcome_of_both_shapes(INGESTOR_OUTCOMES, code, None),
            expected,
            "{code}"
        );
    }
}

#[test]
fn a_lookup_answer_says_whether_the_queue_is_missing_refused_or_undecided() {
    let entity = || MissingExternalEntity {
        kind: "SQS queue",
        name: "orders".to_string(),
    };
    for missing in [
        "AWS.SimpleQueueService.NonExistentQueue",
        "QueueDoesNotExist",
    ] {
        let answer = request_answer(missing, None, None).verified("a code");
        assert!(answer.names_a_missing_queue(), "{missing}");
        assert_eq!(
            answer.verification(entity(), INGESTOR_OUTCOMES),
            EntityVerificationError::Missing(entity()),
            "{missing}"
        );
    }
    for code in ["AccessDenied", "InvalidClientTokenId"] {
        let denied = request_answer(code, None, None).verified("a code");
        assert!(!denied.names_a_missing_queue());
        assert_eq!(
            denied.verification(entity(), SQS_EMITTER_OUTCOMES),
            EntityVerificationError::Refused {
                kind: "SQS queue",
                name: "orders".to_string(),
            },
            "{code}"
        );
    }
    let throttled = request_answer("RequestThrottled", None, None).verified("a code");
    assert_eq!(
        throttled.verification(entity(), SQS_EMITTER_OUTCOMES),
        EntityVerificationError::Unavailable {
            kind: "SQS queue",
            name: "orders".to_string(),
        }
    );
}

#[test]
fn an_answer_prints_its_request_and_code_and_never_the_services_message() {
    let answer = request_answer(
        "InvalidParameterValue",
        Some("the message body carried secret-7f3a"),
        None,
    )
    .verified("a code");
    let printed = answer.to_string();
    assert_eq!(
        printed,
        "SQS SendMessage failed: the queue service answered InvalidParameterValue"
    );
    assert!(!format!("{answer:?}").contains("secret-7f3a"));
    let report = answer.report(EntityVerificationError::Unavailable {
        kind: "SQS queue",
        name: "orders".to_string(),
    });
    assert!(!format!("{report:#}").contains("secret-7f3a"));
    assert!(!format!("{report:?}").contains("secret-7f3a"));
}

#[test]
fn a_refused_message_is_named_alike_whichever_request_shape_carried_it() {
    let single =
        request_answer("InvalidMessageContents", Some("bad body"), None).verified("a code");
    let batch = entry_answer("InvalidMessageContents", Some("bad body"), true).verified("a code");
    assert_eq!(single.refusal_reason(), batch.refusal_reason());
    assert_eq!(
        single.refusal_reason(),
        "the queue service refused the message with InvalidMessageContents"
    );
    let too_long = entry_answer("MessageTooLong", None, true).verified("a code");
    assert!(too_long.is_message_too_long());
    assert!(!single.is_message_too_long());
}

/// A code an answer names: one an SQS entity declares, or one neither declares.
#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedCode {
    Declared(u8),
    Undeclared(u16),
}

/// A message an answer carries: text around, possibly, one fragment a declaration names, in any
/// letter case, and always a marker the answer must never print.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedMessage {
    before: u8,
    fragment: Option<u8>,
    uppercase: u16,
    after: u8,
}

/// Whose fault an answer names, and whether it is a whole request's or one batch entry's.
#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedShape {
    /// A request's error, with the fault its query-compatible header names, if it names one.
    Request { fault: Option<bool> },
    /// One entry of a batch, by the sender's fault or not.
    Entry { sender_fault: bool },
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAnswer {
    code: GeneratedCode,
    message: Option<GeneratedMessage>,
    shape: GeneratedShape,
}

/// The marker every generated message carries, which no printed answer may show.
const MESSAGE_MARKER: &str = "payload-7f3a";

/// Text the generator places around a message's fragment.
const FILLER: [&str; 4] = [
    "",
    "Reason: ",
    "One or more parameters are invalid. ",
    "Value x ",
];

/// Every code and every text fragment the two SQS entities declare, in their declared order.
struct DeclaredAnswers {
    codes: Vec<&'static str>,
    fragments: Vec<&'static str>,
}

impl DeclaredAnswers {
    fn collect() -> Self {
        let mut codes = Vec::new();
        let mut fragments = Vec::new();
        for rule in SQS_EMITTER_OUTCOMES.iter().chain(INGESTOR_OUTCOMES) {
            match rule.answer {
                ExternalResponseCode::Code(code) => codes.push(code),
                ExternalResponseCode::CodeWithText { code, text } => {
                    codes.push(code);
                    fragments.push(text);
                }
                ExternalResponseCode::Number(_)
                | ExternalResponseCode::Class(_)
                | ExternalResponseCode::Text(_) => {
                    panic!("SQS declarations name a code, never a number, a class or only a text")
                }
            }
        }
        Self { codes, fragments }
    }

    fn code(&self, generated: &GeneratedCode) -> String {
        match generated {
            GeneratedCode::Declared(index) => {
                self.codes[usize::from(*index) % self.codes.len()].to_string()
            }
            GeneratedCode::Undeclared(value) => format!("Undeclared{value}"),
        }
    }

    fn message(&self, generated: &GeneratedMessage) -> String {
        let mut message = FILLER[usize::from(generated.before) % FILLER.len()].to_string();
        if let Some(index) = generated.fragment {
            let fragment = self.fragments[usize::from(index) % self.fragments.len()];
            for (position, character) in fragment.chars().enumerate() {
                let upper = ((generated.uppercase >> (position % 16)) & 1) == 1;
                if upper {
                    message.push(character.to_ascii_uppercase());
                } else {
                    message.push(character);
                }
            }
        }
        message.push(' ');
        message.push_str(MESSAGE_MARKER);
        message.push_str(FILLER[usize::from(generated.after) % FILLER.len()]);
        message
    }
}

/// The outcome `declared` gives an answer, read independently of the answer's own reading: the
/// service's own fault is transient, and otherwise the first declaration naming the code, and the
/// fragment where it names one, in any letter case, decides; an answer none names is transient.
fn expected_outcome(
    declared: &[ExternalOutcomeDeclaration],
    code: &str,
    message: Option<&str>,
    service_fault: bool,
) -> ConnectorOutcome {
    if service_fault {
        return ConnectorOutcome::Transient;
    }
    for rule in declared {
        let matches = match rule.answer {
            ExternalResponseCode::Code(declared_code) => declared_code == code,
            ExternalResponseCode::CodeWithText {
                code: declared_code,
                text,
            } => match message {
                Some(message) => {
                    declared_code == code
                        && message
                            .to_ascii_lowercase()
                            .contains(&text.to_ascii_lowercase())
                }
                None => false,
            },
            ExternalResponseCode::Class(class) => code.starts_with(class),
            ExternalResponseCode::Number(_) | ExternalResponseCode::Text(_) => false,
        };
        if matches {
            return rule.outcome;
        }
    }
    ConnectorOutcome::Transient
}

#[test]
fn bolero_sqs_answers_keep_their_code_and_get_the_outcome_both_entities_declare_for_them() {
    let declared = DeclaredAnswers::collect();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<GeneratedAnswer>()
        .for_each(|generated| {
            let code = declared.code(&generated.code);
            let message = generated
                .message
                .as_ref()
                .map(|message| declared.message(message));
            let (answer, service_fault) = match generated.shape {
                GeneratedShape::Request { fault } => {
                    let named = match fault {
                        Some(true) => Some("Receiver"),
                        Some(false) => Some("Sender"),
                        None => None,
                    };
                    let answer = request_answer(&code, message.as_deref(), named);
                    (answer, fault == Some(true))
                }
                GeneratedShape::Entry { sender_fault } => {
                    let answer = entry_answer(&code, message.as_deref(), sender_fault);
                    (answer, !sender_fault)
                }
            };
            let answer = answer.verified("a generated code is never empty");
            assert_eq!(answer.external_code().as_str(), code);
            for table in [SQS_EMITTER_OUTCOMES, INGESTOR_OUTCOMES] {
                assert_eq!(
                    answer.outcome(table),
                    expected_outcome(table, &code, message.as_deref(), service_fault),
                    "{code} {message:?} service fault {service_fault}"
                );
            }
            assert!(!answer.to_string().contains(MESSAGE_MARKER));
            assert!(!format!("{answer:?}").contains(MESSAGE_MARKER));
            assert!(!answer.refusal_reason().contains(MESSAGE_MARKER));
        });
}
