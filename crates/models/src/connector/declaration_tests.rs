//! Owner checks for the types an entity's declaration gives its envelope values.
//!
//! Layer: test harness.
//! - **Owns.** Evidence that each property type and each envelope clause names the schema type its
//!   value has, that declared outcomes classify the answers they name, and which answers can
//!   reject a record.
//! - **Depends on.** The declaration shapes and the schema types.
//! - **Must not know.** Any connector, the grammar, or how a value is checked or evaluated.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns declaration type evidence")
)]

use strum::IntoEnumIterator as _;

use super::{
    ConnectorOutcome, EnvelopeClauseForm, EnvelopeClauseKind, EnvelopeValueType, ExternalAnswers,
    ExternalCodeDeclaration, ExternalOutcomeDeclaration, ExternalResponseCode, PropertyType,
};
use crate::ParseAsType;

#[test]
fn external_outcomes_match_borrowed_codes_and_declared_text_fragments() {
    let declaration = ExternalCodeDeclaration {
        space: "fixture codes",
        form: "status or driver diagnosis",
        example: "23505",
        outcomes: &[
            ExternalOutcomeDeclaration {
                answer: ExternalResponseCode::Code("23505"),
                outcome: ConnectorOutcome::RecordRejection,
            },
            ExternalOutcomeDeclaration {
                answer: ExternalResponseCode::Text("permission refused"),
                outcome: ConnectorOutcome::Misconfiguration,
            },
            ExternalOutcomeDeclaration {
                answer: ExternalResponseCode::Number(503),
                outcome: ConnectorOutcome::Transient,
            },
        ],
    };
    let code = String::from("23505");
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::Code(&code)),
        Some(ConnectorOutcome::RecordRejection)
    );
    let diagnostic = String::from("request failed: permission refused by the peer");
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::Text(&diagnostic)),
        Some(ConnectorOutcome::Misconfiguration)
    );
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::Number(503)),
        Some(ConnectorOutcome::Transient)
    );
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::Text(&code)),
        None
    );
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::Code(&diagnostic)),
        None
    );
    for answer in [
        ExternalResponseCode::Code(&code),
        ExternalResponseCode::Text(&diagnostic),
        ExternalResponseCode::Number(503),
        ExternalResponseCode::Number(502),
    ] {
        assert_eq!(
            ExternalOutcomeDeclaration::outcome_of(declaration.outcomes, answer),
            declaration.outcome_of(answer),
            "{answer}"
        );
        assert_eq!(ExternalOutcomeDeclaration::outcome_of(&[], answer), None);
    }
}

/// A declared class covers every code that begins with it, a code declared before its class
/// decides first, and a class names nothing but the codes of that class.
#[test]
fn a_declared_class_covers_the_codes_it_begins_and_yields_to_a_code_declared_first() {
    let declaration = ExternalCodeDeclaration {
        space: "fixture SQLSTATE",
        form: "five characters",
        example: "23505",
        outcomes: &[
            ExternalOutcomeDeclaration {
                answer: ExternalResponseCode::Code("23P01"),
                outcome: ConnectorOutcome::Misconfiguration,
            },
            ExternalOutcomeDeclaration {
                answer: ExternalResponseCode::Class("23"),
                outcome: ConnectorOutcome::RecordRejection,
            },
        ],
    };
    for code in ["23000", "23505", "23514"] {
        let code = String::from(code);
        assert_eq!(
            declaration.outcome_of(ExternalResponseCode::Code(&code)),
            Some(ConnectorOutcome::RecordRejection),
            "{code}"
        );
    }
    let first = String::from("23P01");
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::Code(&first)),
        Some(ConnectorOutcome::Misconfiguration)
    );
    for answer in ["22023", "2", "3"] {
        let answer = String::from(answer);
        assert_eq!(
            declaration.outcome_of(ExternalResponseCode::Code(&answer)),
            None,
            "{answer}"
        );
    }
    let text = String::from("23505");
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::Text(&text)),
        None
    );
    assert_eq!(ExternalResponseCode::Class("23").to_string(), "class 23");
}

#[test]
fn a_code_with_text_matches_its_code_alone_or_its_code_and_a_fragment_in_any_letter_case() {
    let outcomes = [
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::CodeWithText {
                code: "InvalidParameterValue",
                text: "deduplication",
            },
            outcome: ConnectorOutcome::Transient,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::CodeWithText {
                code: "InvalidParameterValue",
                text: "message body",
            },
            outcome: ConnectorOutcome::RecordRejection,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("AccessDenied"),
            outcome: ConnectorOutcome::Misconfiguration,
        },
    ];
    let code = String::from("InvalidParameterValue");
    let body = String::from("Reason: the MESSAGE Body is not accepted.");
    assert_eq!(
        ExternalOutcomeDeclaration::outcome_of(
            &outcomes,
            ExternalResponseCode::CodeWithText {
                code: &code,
                text: &body,
            },
        ),
        Some(ConnectorOutcome::RecordRejection),
        "the fragment matches in any letter case"
    );
    let both = String::from("the message body names a Deduplication id");
    assert_eq!(
        ExternalOutcomeDeclaration::outcome_of(
            &outcomes,
            ExternalResponseCode::CodeWithText {
                code: &code,
                text: &both,
            },
        ),
        Some(ConnectorOutcome::Transient),
        "the first declaration whose fragment the text holds decides"
    );
    let other = String::from("the delay is not valid for this queue");
    assert_eq!(
        ExternalOutcomeDeclaration::outcome_of(
            &outcomes,
            ExternalResponseCode::CodeWithText {
                code: &code,
                text: &other,
            },
        ),
        None,
        "a code whose text holds no declared fragment is not classified"
    );
    assert_eq!(
        ExternalOutcomeDeclaration::outcome_of(&outcomes, ExternalResponseCode::Code(&code)),
        None,
        "a declared fragment needs the answer's text"
    );
    let denied = String::from("AccessDenied");
    assert_eq!(
        ExternalOutcomeDeclaration::outcome_of(
            &outcomes,
            ExternalResponseCode::CodeWithText {
                code: &denied,
                text: &body,
            },
        ),
        Some(ConnectorOutcome::Misconfiguration),
        "a declared code alone classifies its code whatever text the answer carries"
    );
    let throttled = String::from("RequestThrottled");
    assert_eq!(
        ExternalOutcomeDeclaration::outcome_of(
            &outcomes,
            ExternalResponseCode::CodeWithText {
                code: &throttled,
                text: &body,
            },
        ),
        None,
        "the fragment of another code's declaration does not match"
    );
    assert_eq!(
        ExternalOutcomeDeclaration::outcome_of(&outcomes, ExternalResponseCode::Text(&body)),
        None,
        "text without a code matches no code"
    );
    assert_eq!(
        outcomes[0].answer.to_string(),
        "InvalidParameterValue with text containing deduplication"
    );
}

/// A declared class covers a code with text by the code it carries, whatever the text.
#[test]
fn a_declared_class_covers_a_code_with_text_by_its_code_whatever_its_text() {
    let declaration = ExternalCodeDeclaration {
        space: "fixture SQLSTATE",
        form: "five characters",
        example: "23505",
        outcomes: &[ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Class("23"),
            outcome: ConnectorOutcome::RecordRejection,
        }],
    };
    let detail = String::from("duplicate key value violates unique constraint");
    let covered = String::from("23505");
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::CodeWithText {
            code: &covered,
            text: &detail,
        }),
        Some(ConnectorOutcome::RecordRejection)
    );
    let outside = String::from("22023");
    assert_eq!(
        declaration.outcome_of(ExternalResponseCode::CodeWithText {
            code: &outside,
            text: &detail,
        }),
        None
    );
}

/// Every text holds an empty fragment, as it does for a declared text alone, so a code declared
/// with one classifies every answer of its code, an empty text included.
#[test]
fn a_code_with_an_empty_fragment_matches_every_text_of_its_code() {
    let outcomes = [ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::CodeWithText {
            code: "InvalidParameterValue",
            text: "",
        },
        outcome: ConnectorOutcome::RecordRejection,
    }];
    let code = String::from("InvalidParameterValue");
    for text in ["", "the message body is not accepted"] {
        let text = String::from(text);
        assert_eq!(
            ExternalOutcomeDeclaration::outcome_of(
                &outcomes,
                ExternalResponseCode::CodeWithText {
                    code: &code,
                    text: &text,
                },
            ),
            Some(ConnectorOutcome::RecordRejection),
            "{text:?}"
        );
    }
}

/// Only answers that can judge a single record can reject one. The declaration of every entity
/// kind checks, at compile time, that an entity whose answers never judge a record declares no
/// record rejection, through these two facts.
#[test]
fn only_an_entity_whose_answers_judge_records_can_declare_a_record_rejection() {
    assert!(ExternalAnswers::Classified.judges_records());
    assert!(!ExternalAnswers::WholeOperation.judges_records());
    assert!(!ExternalAnswers::None.judges_records());
    assert!(!ExternalAnswers::WholeOperation.is_none());

    let transient = ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(503),
        outcome: ConnectorOutcome::Transient,
    };
    let misconfigured = ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(403),
        outcome: ConnectorOutcome::Misconfiguration,
    };
    let rejection = ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(400),
        outcome: ConnectorOutcome::RecordRejection,
    };
    assert!(!ExternalOutcomeDeclaration::rejects_a_record(&[]));
    assert!(!ExternalOutcomeDeclaration::rejects_a_record(&[
        transient,
        misconfigured
    ]));
    assert!(ExternalOutcomeDeclaration::rejects_a_record(&[
        transient,
        misconfigured,
        rejection
    ]));
}

#[test]
fn a_property_value_has_exactly_the_schema_type_its_property_type_names() {
    let expected = [
        (PropertyType::U8, ParseAsType::U8),
        (PropertyType::I8, ParseAsType::I8),
        (PropertyType::U16, ParseAsType::U16),
        (PropertyType::I16, ParseAsType::I16),
        (PropertyType::U32, ParseAsType::U32),
        (PropertyType::I32, ParseAsType::I32),
        (PropertyType::U64, ParseAsType::U64),
        (PropertyType::I64, ParseAsType::I64),
        (PropertyType::Bool, ParseAsType::Bool),
        (PropertyType::String, ParseAsType::String),
        (PropertyType::Datetime, ParseAsType::Datetime),
        (PropertyType::Bytes, ParseAsType::Bytes),
    ];
    assert_eq!(
        PropertyType::iter().count(),
        expected.len(),
        "every property type has its schema type"
    );
    for (property_type, schema_type) in expected {
        assert_eq!(ParseAsType::from(property_type), schema_type);
        assert_eq!(
            property_type.to_string(),
            schema_type.to_string(),
            "a property type is written as the schema type of its value"
        );
    }
}

#[test]
fn each_envelope_clause_takes_the_form_its_value_has() {
    for kind in EnvelopeClauseKind::iter() {
        let expected = match kind {
            EnvelopeClauseKind::Key => EnvelopeClauseForm::Expression(EnvelopeValueType::Key),
            EnvelopeClauseKind::PartitionFromBranch => EnvelopeClauseForm::Flag,
            EnvelopeClauseKind::Persistent
            | EnvelopeClauseKind::Mandatory
            | EnvelopeClauseKind::Retain => EnvelopeClauseForm::Flag,
            EnvelopeClauseKind::DeliverAfter | EnvelopeClauseKind::Delay => {
                EnvelopeClauseForm::Duration
            }
            EnvelopeClauseKind::Timestamp => {
                EnvelopeClauseForm::Expression(PropertyType::Datetime.into())
            }
            EnvelopeClauseKind::ReplyTo
            | EnvelopeClauseKind::MessageId
            | EnvelopeClauseKind::DeduplicationId => {
                EnvelopeClauseForm::Expression(PropertyType::String.into())
            }
        };
        assert_eq!(kind.form(), expected, "{}", kind.keywords());
    }
}
