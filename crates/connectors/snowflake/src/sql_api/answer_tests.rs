//! Outside the layer order: what the documented answers, and broken ones, are read as.

use serde_json::{Value as Json, json};

use super::*;

/// The statement of the documentation's examples.
const HANDLE: &str = "e4ce975e-f7ff-4b5e-b15e-bf25f59371ae";

fn handle() -> StatementHandle {
    StatementHandle::parse(HANDLE).expect("the handle is one")
}

/// The answer to an insert of `count` rows.
fn inserted(count: &str) -> Json {
    json!({
        "code": "090001",
        "sqlState": "00000",
        "message": "Statement executed successfully.",
        "statementHandle": HANDLE,
        "createdOn": 1_620_151_693_299_i64,
        "statementStatusUrl": format!("/api/v2/statements/{HANDLE}?requestId=1&partition=0"),
        "resultSetMetaData": {
            "format": "jsonv2",
            "numRows": 1,
            "rowType": [{
                "name": "number of rows inserted", "type": "fixed", "length": null,
                "precision": 19, "scale": 0, "nullable": false,
            }],
            "partitionInfo": [{"rowCount": 1, "uncompressedSize": 5}],
        },
        "data": [[count]],
        "stats": {
            "numRowsInserted": count.parse::<u64>().unwrap_or(0),
            "numRowsUpdated": 0,
            "numRowsDeleted": 0,
            "numDuplicateRowsUpdated": 0,
        },
    })
}

/// `answer` with the value at `pointer` replaced, or removed where there is none.
fn with(mut answer: Json, pointer: &str, value: Option<Json>) -> Json {
    match value {
        Some(value) => match answer.pointer_mut(pointer) {
            Some(place) => *place = value,
            None => panic!("{pointer} is part of the answer"),
        },
        None => {
            let (parent, member) = pointer.rsplit_once('/').expect("the pointer has a parent");
            answer
                .pointer_mut(parent)
                .and_then(Json::as_object_mut)
                .expect("the parent is an object")
                .remove(member)
                .expect("the member is part of the answer");
        }
    }
    answer
}

/// How many rows the answer says an insert added, or why it says nothing certain.
fn count_of(answer: &Json) -> std::result::Result<u64, AnswerError> {
    let body = answer.to_string();
    let read = StatementAnswer::read(Question::Submission, StatusCode::OK, body.as_bytes());
    let result = match read {
        Ok(StatementAnswer::Finished(result)) => result,
        Ok(other) => panic!("status 200 is no {other:?}"),
        Err(error) => return Err(error.current_context().clone()),
    };
    result
        .inserted_rows()
        .map_err(|error| error.current_context().clone())
}

#[test]
fn a_finished_insert_states_its_rows() {
    assert_eq!(count_of(&inserted("2")), Ok(2));
    assert_eq!(count_of(&inserted("0")), Ok(0));
    // The statistics are optional, and so is the size of a part.
    let without_statistics = with(inserted("2"), "/stats", None);
    assert_eq!(count_of(&without_statistics), Ok(2));
    let without_size = with(
        inserted("2"),
        "/resultSetMetaData/partitionInfo/0/uncompressedSize",
        None,
    );
    assert_eq!(count_of(&without_size), Ok(2));
}

#[test]
fn an_answer_that_contradicts_itself_confirms_nothing() {
    let part = |rows: Json| json!([{ "rowCount": rows }]);
    for (pointer, value, expected) in [
        ("/statementHandle", None, Contradiction::NoStatement),
        (
            "/statementHandle",
            Some(json!("")),
            Contradiction::NoStatement,
        ),
        (
            "/statementHandle",
            Some(json!("../admin")),
            Contradiction::NoStatement,
        ),
        ("/code", Some(json!("391908")), Contradiction::Incomplete),
        ("/resultSetMetaData", None, Contradiction::NoDescription),
        (
            "/resultSetMetaData/numRows",
            None,
            Contradiction::NoDescription,
        ),
        (
            "/resultSetMetaData/rowType",
            None,
            Contradiction::NoDescription,
        ),
        (
            "/resultSetMetaData/rowType",
            Some(json!([])),
            Contradiction::NoDescription,
        ),
        (
            "/resultSetMetaData/partitionInfo",
            None,
            Contradiction::NoDescription,
        ),
        ("/data", None, Contradiction::NoDescription),
        ("/data", Some(Json::Null), Contradiction::NoDescription),
        ("/resultSetMetaData/format", None, Contradiction::Format),
        (
            "/resultSetMetaData/format",
            Some(json!("json")),
            Contradiction::Format,
        ),
        (
            "/resultSetMetaData/numRows",
            Some(json!(2)),
            Contradiction::Rows,
        ),
        (
            "/resultSetMetaData/partitionInfo",
            Some(part(json!(2))),
            Contradiction::Rows,
        ),
        (
            "/resultSetMetaData/partitionInfo",
            Some(json!([])),
            Contradiction::Rows,
        ),
        ("/data", Some(json!([])), Contradiction::Rows),
        ("/data", Some(json!([["2"], ["2"]])), Contradiction::Rows),
        ("/data/0/0", Some(Json::Null), Contradiction::Count),
        ("/data/0/0", Some(json!("")), Contradiction::Count),
        ("/data/0/0", Some(json!("-2")), Contradiction::Count),
        ("/data/0/0", Some(json!("+2")), Contradiction::Count),
        ("/data/0/0", Some(json!("2.0")), Contradiction::Count),
        (
            "/data/0/0",
            Some(json!("18446744073709551616")),
            Contradiction::Count,
        ),
        (
            "/stats/numRowsInserted",
            Some(json!(3)),
            Contradiction::Count,
        ),
        (
            "/stats/numRowsUpdated",
            Some(json!(1)),
            Contradiction::Count,
        ),
        (
            "/stats/numRowsDeleted",
            Some(json!(1)),
            Contradiction::Count,
        ),
        (
            "/stats/numDuplicateRowsUpdated",
            Some(json!(1)),
            Contradiction::Count,
        ),
    ] {
        let answer = with(inserted("2"), pointer, value.clone());
        assert_eq!(
            count_of(&answer),
            Err(AnswerError::Contradictory(expected)),
            "{pointer} as {value:?}"
        );
    }
}

#[test]
fn a_count_spread_over_rows_or_columns_is_none() {
    let mut two_rows = inserted("1");
    two_rows["resultSetMetaData"]["numRows"] = json!(2);
    two_rows["resultSetMetaData"]["partitionInfo"] = json!([{"rowCount": 2}]);
    two_rows["data"] = json!([["1"], ["1"]]);
    let mut two_parts = inserted("1");
    two_parts["resultSetMetaData"]["numRows"] = json!(2);
    two_parts["resultSetMetaData"]["partitionInfo"] = json!([{"rowCount": 1}, {"rowCount": 1}]);
    let mut two_columns = inserted("1");
    two_columns["resultSetMetaData"]["rowType"] = json!([{"name": "a"}, {"name": "b"}]);
    two_columns["data"] = json!([["1", "0"]]);
    for answer in [two_rows, two_parts, two_columns] {
        assert_eq!(
            count_of(&answer),
            Err(AnswerError::Contradictory(Contradiction::Count)),
            "{answer}"
        );
    }
}

#[test]
fn a_body_that_breaks_off_or_has_other_types_is_malformed() {
    let whole = inserted("2").to_string();
    for end in 0..whole.len() {
        let read = StatementAnswer::read(
            Question::Submission,
            StatusCode::OK,
            &whole.as_bytes()[..end],
        );
        let error = read.expect_err("the body breaks off");
        assert!(
            matches!(error.current_context(), AnswerError::Malformed { .. }),
            "after {end} bytes: {error:?}"
        );
    }
    for (pointer, value) in [
        ("/statementHandle", json!(7)),
        ("/code", json!(90_001)),
        ("/resultSetMetaData/numRows", json!("1")),
        ("/resultSetMetaData/numRows", json!(-1)),
        ("/resultSetMetaData/numRows", json!(1.0)),
        ("/resultSetMetaData/partitionInfo/0/rowCount", json!(null)),
        ("/resultSetMetaData/rowType/0/name", json!(null)),
        ("/data", json!("2")),
        ("/data", json!({"0": ["2"]})),
        ("/data/0", json!("2")),
        ("/data/0", json!([])),
        ("/data/0", json!(["2", "2"])),
        ("/data/0/0", json!(2)),
        ("/stats/numRowsInserted", json!("2")),
        // The values of an object's members, in their order, are not that object.
        (
            "/resultSetMetaData",
            json!(["jsonv2", 1, [{"name": "rows"}], [{"rowCount": 1}]]),
        ),
        ("/resultSetMetaData/rowType/0", json!(["rows"])),
        ("/resultSetMetaData/partitionInfo/0", json!([1])),
        ("/stats", json!([2, 0, 0, 0])),
    ] {
        let answer = with(inserted("2"), pointer, Some(value.clone()));
        assert!(
            matches!(count_of(&answer), Err(AnswerError::Malformed { .. })),
            "{pointer} as {value}"
        );
    }
    let values = json!(["333334", "00000", HANDLE]).to_string();
    for status in [StatusCode::ACCEPTED, StatusCode::UNPROCESSABLE_ENTITY] {
        let read = StatementAnswer::read(Question::Submission, status, values.as_bytes());
        let error = read.expect_err("the body is no object");
        assert!(
            matches!(error.current_context(), AnswerError::Malformed { .. }),
            "{status}: {error:?}"
        );
    }
    let twice = whole.replacen("\"data\"", "\"data\":[[\"9\"]],\"data\"", 1);
    let read = StatementAnswer::read(Question::Submission, StatusCode::OK, twice.as_bytes());
    let error = read.expect_err("the body states its rows twice");
    assert!(
        matches!(error.current_context(), AnswerError::Malformed { .. }),
        "{error:?}"
    );
}

#[test]
fn a_running_statement_is_known_by_its_handle() {
    // The documentation's answer to a statement that outlasts 45 seconds.
    let running = json!({
        "code": "333334",
        "message": "Asynchronous execution in progress. Use provided query id to perform query \
                    monitoring and management.",
        "statementHandle": HANDLE,
        "statementStatusUrl": format!("/api/v2/statements/{HANDLE}"),
    })
    .to_string();
    for (question, status) in [
        (Question::Submission, StatusCode::ACCEPTED),
        (Question::Status(&handle()), StatusCode::ACCEPTED),
        (Question::Status(&handle()), StatusCode::TOO_MANY_REQUESTS),
    ] {
        let read = StatementAnswer::read(question, status, running.as_bytes());
        match read.expect("the answer is documented") {
            StatementAnswer::Running(named) => assert_eq!(named, handle()),
            other => panic!("{status} is no {other:?}"),
        }
    }
    let other = StatementHandle::parse("another").expect("the handle is one");
    for status in [StatusCode::ACCEPTED, StatusCode::TOO_MANY_REQUESTS] {
        let read = StatementAnswer::read(Question::Status(&other), status, running.as_bytes());
        let error = read.expect_err("the answer is about another statement");
        assert_eq!(
            *error.current_context(),
            AnswerError::Contradictory(Contradiction::OtherStatement)
        );
    }
    let read = StatementAnswer::read(Question::Submission, StatusCode::ACCEPTED, b"{}");
    let error = read.expect_err("nothing could ask about the statement again");
    assert_eq!(
        *error.current_context(),
        AnswerError::Contradictory(Contradiction::NoStatement)
    );
}

#[test]
fn a_failed_statement_keeps_its_codes_and_not_its_message() {
    let failed = json!({
        "code": "002140",
        "sqlState": "42601",
        "message": "SQL compilation error near 'the patient''s name'",
        "statementHandle": HANDLE,
        "createdOn": 1_597_090_533_987_i64,
    });
    let codes = OutcomeCodes {
        code: Some("002140".to_owned()),
        sql_state: Some("42601".to_owned()),
    };
    for (question, status) in [
        (Question::Submission, StatusCode::UNPROCESSABLE_ENTITY),
        (Question::Submission, StatusCode::REQUEST_TIMEOUT),
        (
            Question::Status(&handle()),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
    ] {
        let body = failed.to_string();
        let read = StatementAnswer::read(question, status, body.as_bytes());
        match read.expect("the answer is documented") {
            StatementAnswer::Failed(read) => assert_eq!(read, codes),
            other => panic!("{status} is no {other:?}"),
        }
    }
    let other = StatementHandle::parse("another").expect("the handle is one");
    let body = failed.to_string();
    let read = StatementAnswer::read(
        Question::Status(&other),
        StatusCode::UNPROCESSABLE_ENTITY,
        body.as_bytes(),
    );
    let error = read.expect_err("the failure is another statement's");
    assert_eq!(
        *error.current_context(),
        AnswerError::Contradictory(Contradiction::OtherStatement)
    );
}

#[test]
fn a_cancelled_statement_is_told_by_either_code() {
    for (code, sql_state, cancelled) in [
        ("000604", "57014", true),
        ("000604", "", true),
        ("", "57014", true),
        ("000630", "57014", true),
        ("002140", "42601", false),
        ("", "", false),
    ] {
        let body = json!({"code": code, "sqlState": sql_state, "statementHandle": HANDLE});
        let body = body.to_string();
        let read = StatementAnswer::read(
            Question::Submission,
            StatusCode::UNPROCESSABLE_ENTITY,
            body.as_bytes(),
        );
        match read.expect("the status says that the statement failed") {
            StatementAnswer::Failed(codes) => {
                assert_eq!(codes.say_cancelled(), cancelled, "{codes:?}");
            }
            other => panic!("the statement failed and is no {other:?}"),
        }
    }
}

#[test]
fn a_code_that_is_none_is_left_out() {
    for code in ["", "a value of a row", "12345678901234567", "4\u{fc}601"] {
        let body = json!({"code": code, "sqlState": code, "statementHandle": HANDLE});
        let body = body.to_string();
        let read = StatementAnswer::read(
            Question::Submission,
            StatusCode::UNPROCESSABLE_ENTITY,
            body.as_bytes(),
        );
        match read.expect("the status says that the statement failed") {
            StatementAnswer::Failed(codes) => assert_eq!(codes, OutcomeCodes::default()),
            other => panic!("the statement failed and is no {other:?}"),
        }
    }
}

/// Snowflake documents that each answer about a failed statement names it. One that names none
/// refuses the request before there was a statement, and an earlier request for the same statement
/// may have written its rows.
#[test]
fn a_failure_that_names_no_statement_refuses_the_request() {
    let codes = OutcomeCodes {
        code: Some("390201".to_owned()),
        sql_state: Some("08004".to_owned()),
    };
    let mut nameless = json!({
        "code": "390201",
        "sqlState": "08004",
        "message": "The requested warehouse does not exist or not authorized.",
    });
    for writes_null in [false, true] {
        if writes_null {
            nameless["statementHandle"] = Json::Null;
        }
        let body = nameless.to_string();
        for (question, status) in [
            (Question::Submission, StatusCode::UNPROCESSABLE_ENTITY),
            (Question::Submission, StatusCode::REQUEST_TIMEOUT),
            (
                Question::Status(&handle()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
        ] {
            let read = StatementAnswer::read(question, status, body.as_bytes());
            let error = read.expect_err("no statement failed");
            let codes = codes.clone();
            assert_eq!(
                *error.current_context(),
                AnswerError::Refused { status, codes }
            );
        }
    }
}

#[test]
fn a_status_without_an_outcome_is_told_apart() {
    let hinted = json!({"code": "390318", "message": "the token has expired"}).to_string();
    let codes = OutcomeCodes {
        code: Some("390318".to_owned()),
        sql_state: None,
    };
    for number in 100..600 {
        let status = StatusCode::from_u16(number).expect("the number is a status");
        for question in [Question::Submission, Question::Status(&handle())] {
            let expected = match (number, question) {
                (200 | 202, _) => continue,
                // Tested with the other way Snowflake says that it does not have a statement.
                (404, Question::Status(_)) => continue,
                (400 | 401 | 403 | 404 | 405 | 415 | 422 | 429, _)
                | (408, Question::Submission) => AnswerError::Refused {
                    status,
                    codes: codes.clone(),
                },
                (500 | 503 | 504, _) => AnswerError::Unavailable {
                    status,
                    codes: codes.clone(),
                },
                _ => AnswerError::Undocumented { status },
            };
            let read = StatementAnswer::read(question, status, hinted.as_bytes());
            let error = read.expect_err("the status is no outcome of the statement");
            assert_eq!(*error.current_context(), expected, "{question:?}");
        }
    }
    // The API documents no body for these, so any other text says no more than the status.
    let read = StatementAnswer::read(
        Question::Submission,
        StatusCode::UNAUTHORIZED,
        b"<html>nginx</html>",
    );
    let error = read.expect_err("the status is no outcome of the statement");
    assert_eq!(
        *error.current_context(),
        AnswerError::Refused {
            status: StatusCode::UNAUTHORIZED,
            codes: OutcomeCodes::default(),
        }
    );
}

/// The documentation shows the code for a cancellation. A status read that gets it, or finds
/// nothing at the statement's address, must not take the statement for a failed one: it may have
/// written its rows long ago.
#[test]
fn a_statement_snowflake_does_not_have_did_not_fail() {
    let not_found = json!({
        "code": "000709",
        "sqlState": "02000",
        "message": format!("Statement {HANDLE} not found"),
        "statementHandle": HANDLE,
    })
    .to_string();
    let nameless = json!({"code": "000709", "sqlState": "02000"}).to_string();
    for (status, body) in [
        (StatusCode::UNPROCESSABLE_ENTITY, not_found.as_str()),
        (StatusCode::UNPROCESSABLE_ENTITY, nameless.as_str()),
        (StatusCode::NOT_FOUND, not_found.as_str()),
        (StatusCode::NOT_FOUND, ""),
    ] {
        let read = StatementAnswer::read(Question::Status(&handle()), status, body.as_bytes());
        match read.expect("the answer says that there is no such statement") {
            StatementAnswer::Unknown => {}
            other => panic!("{status} is no {other:?}"),
        }
    }
    // An address that submits statements and is not there is another defect.
    let read = StatementAnswer::read(Question::Submission, StatusCode::NOT_FOUND, b"");
    let error = read.expect_err("the API is not at this origin");
    assert!(
        matches!(error.current_context(), AnswerError::Refused { .. }),
        "{error:?}"
    );
}

#[test]
fn a_cancellation_is_only_a_request() {
    let accepted = json!({"message": "successfully canceled", "statementHandle": HANDLE});
    assert_eq!(
        CancellationAnswer::read(StatusCode::OK, accepted.to_string().as_bytes())
            .expect("the answer is documented"),
        CancellationAnswer::Requested
    );
    let unknown = json!({"code": "000709", "statementHandle": HANDLE}).to_string();
    assert_eq!(
        CancellationAnswer::read(StatusCode::UNPROCESSABLE_ENTITY, unknown.as_bytes())
            .expect("the answer is documented"),
        CancellationAnswer::Refused(OutcomeCodes {
            code: Some("000709".to_owned()),
            sql_state: None,
        })
    );
    let error = CancellationAnswer::read(StatusCode::ACCEPTED, b"{}")
        .expect_err("the status is not documented for a cancellation");
    assert_eq!(
        *error.current_context(),
        AnswerError::Undocumented {
            status: StatusCode::ACCEPTED
        }
    );
}

/// The result of the documentation's "Getting the metadata" example, cut to two rows a part.
fn customers() -> Json {
    json!({
        "statementHandle": HANDLE,
        "resultSetMetaData": {
            "numRows": 3,
            "format": "jsonv2",
            "partitionInfo": [
                {"rowCount": 2, "uncompressedSize": 124_067, "compressedSize": 29_591},
                {"rowCount": 1, "uncompressedSize": 414_841, "compressedSize": 84_469},
            ],
            "rowType": [{"name": "NAME"}, {"name": "ADDRESS"}],
        },
        "data": [["customer1", "1234 \"A\" Avenue"], ["customer2", null]],
    })
}

fn cells(rows: ResultRows<'_>) -> error_stack::Result<Vec<Vec<Option<String>>>, AnswerError> {
    let mut read = Vec::new();
    rows.read(|cells| {
        let mut row = Vec::new();
        for cell in cells {
            row.push(cell.as_ref().map(|Text(text)| text.clone().into_owned()));
        }
        read.push(row);
    })?;
    Ok(read)
}

#[test]
fn every_part_of_a_result_is_read_in_order() {
    let body = customers().to_string();
    let read = StatementAnswer::read(Question::Status(&handle()), StatusCode::OK, body.as_bytes());
    let StatementAnswer::Finished(result) = read.expect("the answer is documented") else {
        panic!("the statement has finished");
    };
    assert_eq!(*result.handle(), handle());
    assert_eq!(result.columns(), ["NAME", "ADDRESS"]);
    assert_eq!(result.parts(), [2, 1]);
    let text = |text: &str| Some(text.to_owned());
    assert_eq!(
        cells(result.first_rows()).expect("the rows are complete"),
        [
            vec![text("customer1"), text("1234 \"A\" Avenue")],
            vec![text("customer2"), None],
        ]
    );
    let further = br#"{"data":[["null",""]]}"#;
    let rows =
        ResultRows::of_further_part(StatusCode::OK, further, 2, 1).expect("the part has rows");
    assert_eq!(
        cells(rows).expect("the rows are complete"),
        [vec![text("null"), text("")]]
    );
    for (body, columns, rows, expected) in [
        (&br#"{"data":[["a","b"]]}"#[..], 2, 2, Contradiction::Rows),
        (br#"{"data":[["a","b"]]}"#, 2, 0, Contradiction::Rows),
        (br#"{"rows":[["a","b"]]}"#, 2, 1, Contradiction::Part),
    ] {
        let read = ResultRows::of_further_part(StatusCode::OK, body, columns, rows).and_then(cells);
        let error = read.expect_err("the part is not the one described");
        assert_eq!(
            *error.current_context(),
            AnswerError::Contradictory(expected)
        );
    }
    let error = ResultRows::of_further_part(StatusCode::ACCEPTED, further, 2, 1)
        .expect_err("a finished statement has all of its result");
    assert_eq!(
        *error.current_context(),
        AnswerError::Undocumented {
            status: StatusCode::ACCEPTED
        }
    );
}

#[test]
fn a_result_without_rows_can_have_no_part() {
    let mut empty = customers();
    empty["resultSetMetaData"]["numRows"] = json!(0);
    empty["data"] = json!([]);
    for parts in [json!([]), json!([{"rowCount": 0}])] {
        empty["resultSetMetaData"]["partitionInfo"] = parts;
        let body = empty.to_string();
        let read = StatementAnswer::read(Question::Submission, StatusCode::OK, body.as_bytes());
        let StatementAnswer::Finished(result) = read.expect("the answer is documented") else {
            panic!("the statement has finished");
        };
        assert_eq!(
            cells(result.first_rows()).expect("no row is missing"),
            Vec::<Vec<Option<String>>>::new()
        );
    }
}

#[test]
fn a_result_wider_than_any_of_this_connector_is_refused() {
    let mut wide = customers();
    let column = |number: usize| json!({ "name": number.to_string() });
    wide["resultSetMetaData"]["rowType"] = (0..MAX_COLUMNS).map(column).collect();
    let widest = wide.to_string();
    let read = StatementAnswer::read(Question::Submission, StatusCode::OK, widest.as_bytes());
    assert!(read.is_ok(), "{read:?}");
    wide["resultSetMetaData"]["rowType"] = (0..=MAX_COLUMNS).map(column).collect();
    let too_wide = wide.to_string();
    let read = StatementAnswer::read(Question::Submission, StatusCode::OK, too_wide.as_bytes());
    let error = read.expect_err("the result has too many columns");
    assert!(
        matches!(error.current_context(), AnswerError::Malformed { .. }),
        "{error:?}"
    );
}

#[test]
fn no_report_quotes_an_answer() {
    let secret = "the patient's name";
    for (status, body) in [
        (StatusCode::OK, json!({"statementHandle": secret})),
        (
            StatusCode::OK,
            with(inserted("2"), "/data/0/0", Some(json!(secret))),
        ),
        (
            StatusCode::OK,
            with(inserted("2"), "/data/0", Some(json!(secret))),
        ),
        (
            StatusCode::OK,
            with(
                inserted("2"),
                "/resultSetMetaData/numRows",
                Some(json!(secret)),
            ),
        ),
        (
            StatusCode::UNAUTHORIZED,
            json!({"code": secret, "message": secret}),
        ),
        (StatusCode::BAD_GATEWAY, json!(secret)),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({"code": 1, "message": secret}),
        ),
    ] {
        let body = body.to_string();
        let error = match StatementAnswer::read(Question::Submission, status, body.as_bytes()) {
            Ok(StatementAnswer::Finished(result)) => {
                result.inserted_rows().expect_err("the answer has no count")
            }
            Ok(other) => panic!("{status} is no {other:?}"),
            Err(error) => error,
        };
        assert!(
            !format!("{error:?}{error:#}").contains("patient"),
            "{error:?}"
        );
    }
}

#[test]
fn a_handle_stands_in_an_address_as_it_is() {
    let longest = "a".repeat(MAX_HANDLE_BYTES);
    for text in [
        HANDLE,
        "01b8-structured-0",
        "async-fail-handle",
        longest.as_str(),
    ] {
        let handle = StatementHandle::parse(text).expect("the handle is one");
        assert_eq!(handle.as_str(), text);
    }
    let too_long = "a".repeat(MAX_HANDLE_BYTES + 1);
    for text in [
        "",
        "a b",
        "a/b",
        "..",
        "a?b",
        "a%2Fb",
        "\u{fc}",
        too_long.as_str(),
    ] {
        assert_eq!(StatementHandle::parse(text), None, "{text}");
    }
}
