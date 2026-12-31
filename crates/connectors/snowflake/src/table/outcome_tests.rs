//! Outside the layer order: what each end of an insert says about its rows, and what each refusal
//! is for the host.

use super::*;
use crate::sql_api::Contradiction;

fn codes(code: Option<&str>, sql_state: Option<&str>) -> OutcomeCodes {
    OutcomeCodes {
        code: code.map(ToOwned::to_owned),
        sql_state: sql_state.map(ToOwned::to_owned),
    }
}

/// The end of an insert whose request got an answer without an outcome.
fn no_outcome(answer: AnswerError) -> Report<RequestError> {
    Report::new(answer).change_context(RequestError::NoOutcome)
}

fn refused(status: u16, codes: OutcomeCodes) -> AnswerError {
    let status = StatusCode::from_u16(status).expect("the number is a status");
    AnswerError::Refused { status, codes }
}

#[test]
fn a_failed_statement_is_judged_by_its_code_and_then_by_its_sqlstate() {
    use ConnectorOutcome::{Misconfiguration, RecordRejection, Transient};

    for (code, sql_state, outcome) in [
        (Some("100072"), Some("22000"), RecordRejection),
        (Some("100078"), Some("22000"), RecordRejection),
        // Snowflake's code is not declared, but the SQLSTATE beside it is.
        (Some("100038"), Some("22018"), RecordRejection),
        (Some("100046"), Some("22003"), RecordRejection),
        (None, Some("22007"), RecordRejection),
        (Some("002003"), Some("42S02"), Misconfiguration),
        (Some("000904"), Some("42000"), Misconfiguration),
        (Some("003001"), Some("42501"), Misconfiguration),
        // The code decides before the class of its SQLSTATE, which would say transient.
        (Some("000606"), Some("57P03"), Misconfiguration),
        // The same SQLSTATE as that of a value that was refused, for another reason.
        (Some("090105"), Some("22000"), Misconfiguration),
        (Some("000604"), Some("57014"), Transient),
        // A code of six digits is none of the classes of SQLSTATEs it begins like.
        (Some("570000"), None, Transient),
        (Some("420000"), None, Transient),
        (Some("000603"), Some("XX000"), Transient),
        (Some("999999"), None, Transient),
        (None, Some("22000"), Transient),
        (None, None, Transient),
    ] {
        let codes = codes(code, sql_state);
        assert_eq!(Refusal::Statement(&codes).outcome(), outcome, "{codes}");
    }
}

#[test]
fn a_refused_request_is_judged_by_its_codes_and_then_by_its_status() {
    use ConnectorOutcome::{Misconfiguration, RecordRejection, Transient};

    for (status, outcome) in [
        (400, Misconfiguration),
        (401, Misconfiguration),
        (403, Misconfiguration),
        (404, Misconfiguration),
        (405, Misconfiguration),
        (415, Misconfiguration),
        (413, RecordRejection),
        (429, Transient),
        (500, Transient),
        (503, Transient),
        (504, Transient),
        // The statuses of a failed statement, where there was no statement.
        (408, Transient),
        (422, Transient),
        // Statuses the SQL API does not document.
        (302, Transient),
        (418, Transient),
        (502, Transient),
    ] {
        let status = StatusCode::from_u16(status).expect("the number is a status");
        let is_too_large = status == StatusCode::PAYLOAD_TOO_LARGE;
        // The entity declares none of these codes.
        let unknown = codes(Some("999999"), Some("22000"));
        for codes in [None, Some(&codes(None, None)), Some(&unknown)] {
            let refusal = Refusal::Request { status, codes };
            assert_eq!(refusal.outcome(), outcome, "{status}");
            assert_eq!(refusal.is_too_large(), is_too_large, "{status}");
        }
        for (code, sql_state, outcome) in [
            (Some("390201"), Some("08004"), Misconfiguration),
            (Some("999999"), Some("42501"), Misconfiguration),
            (Some("100072"), Some("22000"), RecordRejection),
            (None, Some("57014"), Transient),
        ] {
            let codes = codes(code, sql_state);
            let refusal = Refusal::Request {
                status,
                codes: Some(&codes),
            };
            assert_eq!(refusal.outcome(), outcome, "{status}, {codes}");
            assert_eq!(refusal.is_too_large(), is_too_large, "{status}, {codes}");
        }
    }
}

#[test]
fn a_refusal_is_published_with_the_code_it_came_with() {
    let published =
        |refusal: Refusal<'_>| refusal.external_code().map(|code| code.as_str().to_owned());
    let both = codes(Some("100072"), Some("22000"));
    let code = codes(Some("390303"), None);
    let sql_state = codes(None, Some("22000"));
    let none = codes(None, None);
    assert_eq!(
        published(Refusal::Statement(&both)).as_deref(),
        Some("100072 (22000)")
    );
    assert_eq!(
        published(Refusal::Statement(&code)).as_deref(),
        Some("390303")
    );
    // Alone, an SQLSTATE is not in the form the entity declares.
    assert_eq!(published(Refusal::Statement(&sql_state)), None);
    assert_eq!(published(Refusal::Statement(&none)), None);

    let status = StatusCode::UNAUTHORIZED;
    for (codes, code) in [
        (Some(&code), "390303"),
        (Some(&both), "100072 (22000)"),
        (Some(&sql_state), "401"),
        (Some(&none), "401"),
        (None, "401"),
    ] {
        let refusal = Refusal::Request { status, codes };
        assert_eq!(published(refusal).as_deref(), Some(code));
    }
}

#[test]
fn a_refusal_is_found_beneath_every_failure_it_caused() {
    let codes = codes(Some("002003"), Some("42S02"));
    let failed = Report::new(StatementFailure::Failed(codes.clone()));
    assert_eq!(Refusal::beneath(&failed), Some(Refusal::Statement(&codes)));

    let answered = |answer: AnswerError| {
        StatementFailure::or_output::<AppendedRows>(Err(no_outcome(answer)))
            .expect_err("the request gave no outcome")
    };
    for unavailable in [false, true] {
        let status = StatusCode::SERVICE_UNAVAILABLE;
        let codes = codes.clone();
        let failure = answered(match unavailable {
            true => AnswerError::Unavailable { status, codes },
            false => AnswerError::Refused { status, codes },
        });
        let Some(Refusal::Request {
            status: StatusCode::SERVICE_UNAVAILABLE,
            codes: Some(found),
        }) = Refusal::beneath(&failure)
        else {
            panic!("the request was refused: {failure:?}");
        };
        assert_eq!(found.code.as_deref(), Some("002003"));
    }
    let undocumented = answered(AnswerError::Undocumented {
        status: StatusCode::BAD_GATEWAY,
    });
    assert_eq!(
        Refusal::beneath(&undocumented),
        Some(Refusal::Request {
            status: StatusCode::BAD_GATEWAY,
            codes: None,
        })
    );

    for unclear in [
        answered(AnswerError::Malformed { line: 1, column: 2 }),
        answered(AnswerError::Contradictory(Contradiction::Rows)),
        Report::new(StatementFailure::TableChanged),
        Report::new(RequestError::Interrupted).change_context(StatementFailure::Request),
    ] {
        assert_eq!(Refusal::beneath(&unclear), None, "{unclear:#}");
    }
}

/// An end of an insert of two rows and what it shows, for a write that Snowflake cannot have had
/// before and for one that it may have had.
struct End {
    end: error_stack::Result<StatementEnd<AppendedRows>, RequestError>,
    evidence: Evidence,
    first: WriteState,
    repeated: WriteState,
}

fn every_end() -> Vec<End> {
    use WriteState::{NotWritten, Open, Written};

    let late = || Report::new(RequestError::OutOfTime);
    let too_large = AnswerError::Undocumented {
        status: StatusCode::PAYLOAD_TOO_LARGE,
    };
    let bad_gateway = AnswerError::Undocumented {
        status: StatusCode::BAD_GATEWAY,
    };
    let unavailable = AnswerError::Unavailable {
        status: StatusCode::SERVICE_UNAVAILABLE,
        codes: codes(None, None),
    };
    let unclear = |end: Report<RequestError>| (Err(end), Evidence::Unclear, Open, Open);
    let ends = [
        (
            Ok(StatementEnd::Finished(AppendedRows(2))),
            Evidence::Appended(2),
            Written,
            Written,
        ),
        (
            Ok(StatementEnd::Finished(AppendedRows(0))),
            Evidence::Appended(0),
            NotWritten,
            NotWritten,
        ),
        (
            Ok(StatementEnd::Finished(AppendedRows(1))),
            Evidence::Appended(1),
            Open,
            Open,
        ),
        (
            Ok(StatementEnd::Finished(AppendedRows(3))),
            Evidence::Appended(3),
            Open,
            Open,
        ),
        (
            Ok(StatementEnd::Failed(codes(Some("100072"), Some("22000")))),
            Evidence::Failed,
            NotWritten,
            NotWritten,
        ),
        (
            Ok(StatementEnd::Cancelled(late())),
            Evidence::Failed,
            NotWritten,
            NotWritten,
        ),
        (Ok(StatementEnd::Unknown), Evidence::Unclear, Open, Open),
        (
            Err(Report::new(RequestError::NotSent)),
            Evidence::NotTaken,
            NotWritten,
            Open,
        ),
        (
            Err(Report::new(RequestError::NotSigned)),
            Evidence::NotTaken,
            NotWritten,
            Open,
        ),
        (
            Err(no_outcome(refused(401, codes(Some("390303"), None)))),
            Evidence::NotTaken,
            NotWritten,
            Open,
        ),
        (
            Err(no_outcome(refused(429, codes(None, None)))),
            Evidence::NotTaken,
            NotWritten,
            Open,
        ),
        // An answer with the status of a failed statement that names none.
        (
            Err(no_outcome(refused(422, codes(Some("390201"), None)))),
            Evidence::NotTaken,
            NotWritten,
            Open,
        ),
        (
            Err(no_outcome(too_large)),
            Evidence::NotTaken,
            NotWritten,
            Open,
        ),
        unclear(no_outcome(bad_gateway)),
        unclear(no_outcome(unavailable)),
        unclear(no_outcome(AnswerError::Malformed { line: 1, column: 1 })),
        unclear(no_outcome(AnswerError::Contradictory(Contradiction::Count))),
        unclear(late()),
        unclear(Report::new(RequestError::Interrupted)),
        unclear(Report::new(RequestError::Oversized { limit: 1 })),
        unclear(Report::new(RequestError::NoRoom { needed: 1 })),
        unclear(Report::new(RequestError::Stopped)),
    ];
    let mut every = Vec::new();
    for (end, evidence, first, repeated) in ends {
        every.push(End {
            end,
            evidence,
            first,
            repeated,
        });
    }
    every
}

#[test]
fn only_an_exact_count_confirms_a_write_and_only_certainty_frees_its_rows() {
    let rows = NonZeroU64::new(2).expect("two is not zero");
    for may_have in [false, true] {
        for end in every_end() {
            let shown = format!("{:?} after an earlier attempt: {may_have}", end.end);
            let expected = match may_have {
                true => end.repeated,
                false => end.first,
            };
            assert_eq!(AppendedRows::evidence(&end.end), end.evidence, "{shown}");
            assert_eq!(
                WriteState::after(end.evidence, rows, may_have),
                expected,
                "{shown}"
            );
            let state = match AttemptedWrite::after(end.end, rows, may_have) {
                AttemptedWrite::Written => WriteState::Written,
                AttemptedWrite::NotWritten(_) => WriteState::NotWritten,
                AttemptedWrite::Open(_) => WriteState::Open,
            };
            assert_eq!(state, expected, "{shown}");
        }
    }
}

#[test]
fn every_failure_says_what_happened_and_why() {
    let rows = NonZeroU64::new(2).expect("two is not zero");
    let said = |end: error_stack::Result<StatementEnd<AppendedRows>, RequestError>| {
        match AttemptedWrite::after(end, rows, false) {
            AttemptedWrite::NotWritten(failure) | AttemptedWrite::Open(failure) => {
                format!("{failure:#}")
            }
            AttemptedWrite::Written => panic!("the write has a reason to have failed"),
        }
    };
    let late = Report::new(RequestError::OutOfTime);
    for (end, message) in [
        (
            Ok(StatementEnd::Finished(AppendedRows(0))),
            "the table changed after it was checked, so no row was appended",
        ),
        (
            Ok(StatementEnd::Finished(AppendedRows(3))),
            "the statement states 3 appended rows instead of 2",
        ),
        (
            Ok(StatementEnd::Failed(codes(Some("100072"), Some("22000")))),
            "the statement failed: 100072 (22000)",
        ),
        (
            Ok(StatementEnd::Cancelled(late)),
            "the statement took too long and was cancelled: no complete answer arrived in time",
        ),
        (
            Ok(StatementEnd::Unknown),
            "the statement is no longer known",
        ),
        (
            Err(no_outcome(refused(401, codes(Some("390303"), None)))),
            "the request failed: the answer gives no outcome: the request was refused: HTTP \
             status 401 Unauthorized, 390303",
        ),
        (
            Err(Report::new(RequestError::NotSent)),
            "the request failed: no connection could be made",
        ),
    ] {
        assert_eq!(said(end), message);
    }
}
