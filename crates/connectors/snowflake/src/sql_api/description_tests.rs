//! Outside the layer order: what this layer sends and reads, held to the OpenAPI description that
//! Snowflake publishes for its SQL API.
//!
//! - **Owns.** The reading of that description, and the one parameter it leaves out.
//! - **Depends on.** The description in `test_data`, whose origin the `README.md` beside it names,
//!   and the scripted account that records each request.
//! - **Must not know.** How a request is written or an answer is taken apart.

use bytes::Bytes;
use http::StatusCode;
use nervix_execution::{DataKind, Executor, INLINE_JOB_BYTES};
use nervix_test_environment::snowflake::{CapturedRequest, ScriptedReply};
use serde_json::{Value as Json, json};
use uuid::Uuid;

use super::{
    AnswerError, AnswerRoom, Binding, CancellationAnswer, Question, ResultRows, StatementAnswer,
    StatementContext, StatementHandle, StatementNews, StatementOutput, StatementQuestion,
    StatementRequest, StatementResult, Submission,
};
use crate::{
    attempt_time::AttemptTime,
    test_account::{HANDLE, TestAccount, cancelling, cells, result, running},
};

const TOKEN_TYPE: &str = "X-Snowflake-Authorization-Token-Type";
/// The parameter of a repeated submission, which only the API's reference page describes.
const RETRY: &str = "retry";

struct Description(Json);

/// One operation of the API, with the parameters that every operation on its path takes.
struct Operation<'a> {
    description: &'a Description,
    parameters: Vec<&'a Json>,
    definition: &'a Json,
}

/// An answer that the description gives an operation.
struct DescribedAnswer<'a> {
    /// The object it holds. The description names none for most refusals.
    schema: Option<&'a str>,
    body: Json,
}

impl Description {
    fn published() -> Self {
        let text = include_str!("test_data/sqlapi.json");
        Self(serde_json::from_str(text).expect("the description is JSON"))
    }

    /// `part` itself, or what it refers to elsewhere in the description.
    fn resolved<'a>(&'a self, part: &'a Json) -> &'a Json {
        let Some(reference) = part["$ref"].as_str() else {
            return part;
        };
        let place = reference
            .strip_prefix('#')
            .expect("the description refers only to itself");
        self.0
            .pointer(place)
            .expect("the description holds what it refers to")
    }

    /// The operation that `method` requests at `path`, where [`HANDLE`] names the statement.
    fn operation(&self, method: &str, path: &str) -> Operation<'_> {
        let of_path = &self.0["paths"][path.replace(HANDLE, "{statementHandle}")];
        let definition = &of_path[method.to_lowercase()];
        assert!(definition.is_object(), "{method} {path} is no operation");
        let mut parameters = Vec::new();
        for parameter in of_path["parameters"].as_array().expect("a path has some") {
            parameters.push(self.resolved(parameter));
        }
        Operation {
            description: self,
            parameters,
            definition,
        }
    }

    /// Fails unless `value` has only members that `schema` describes, each of its type.
    fn hold(&self, schema: &Json, value: &Json, name: &str) {
        let schema = self.resolved(schema);
        let has_its_type = match schema["type"].as_str().expect("a schema has a type") {
            "string" => value.is_string(),
            "object" => value.is_object(),
            other => panic!("no member of a request is of the type {other}, which {name} is"),
        };
        assert!(has_its_type, "{name} is {value}");
        let described = schema["properties"].as_object();
        // The description says of an object without described members only that it is one.
        let (Some(members), Some(described)) = (value.as_object(), described) else {
            return;
        };
        if described.is_empty() {
            return;
        }
        for (name, member) in members {
            let schema = described.get(name);
            self.hold(schema.expect("the member is described"), member, name);
        }
    }

    /// A value of `schema` with every member it describes, made of the examples it gives.
    fn example(&self, schema: &Json) -> Json {
        let schema = self.resolved(schema);
        if let Some(example) = schema.get("example") {
            return example.clone();
        }
        match schema["type"].as_str().expect("a schema has a type") {
            "string" => json!(""),
            "integer" => json!(0),
            "boolean" => json!(true),
            "array" => json!([self.example(&schema["items"])]),
            "object" => {
                let mut value = json!({});
                let described = schema["properties"].as_object();
                for (name, member) in described.expect("the object has described members") {
                    value[name] = self.example(member);
                }
                value
            }
            other => panic!("the description has the type {other}"),
        }
    }

    /// The finished result that the examples of the description make. They belong to different
    /// results, so the widths and counts are those of the rows.
    fn result(&self) -> Json {
        let mut answer = self.example(&self.0["components"]["schemas"]["ResultSet"]);
        let rows = answer["data"].as_array().expect("the example has rows");
        let (rows, columns) = (rows.len(), rows[0].as_array().map_or(0, Vec::len));
        let described = &mut answer["resultSetMetaData"];
        described["numRows"] = json!(rows);
        described["partitionInfo"][0]["rowCount"] = json!(rows);
        described["rowType"]
            .as_array_mut()
            .expect("the example has columns")
            .truncate(columns);
        answer
    }
}

impl<'a> Operation<'a> {
    fn parameter(&self, place: &str, name: &str) -> Option<&'a Json> {
        for parameter in &self.parameters {
            if parameter["in"] == place && parameter["name"] == name {
                return Some(*parameter);
            }
        }
        None
    }

    /// The answer the description gives for `status`.
    fn answer(&self, status: StatusCode) -> Option<DescribedAnswer<'a>> {
        let described = self.definition["responses"].get(status.as_str())?;
        let described = self.description.resolved(described);
        let schema = &described["content"]["application/json"]["schema"];
        let Some(reference) = schema["$ref"].as_str() else {
            return Some(DescribedAnswer {
                schema: None,
                body: json!({}),
            });
        };
        let name = reference
            .rsplit('/')
            .next()
            .expect("the reference has parts");
        Some(DescribedAnswer {
            schema: Some(name),
            body: match name {
                "ResultSet" => self.description.result(),
                _ => self.description.example(schema),
            },
        })
    }

    /// Fails unless the description has everything `request` consists of, and `request` everything
    /// the description requires.
    fn hold(&self, request: &CapturedRequest) {
        let query = request.query.as_deref().unwrap_or("");
        for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
            let Some(parameter) = self.parameter("query", &name) else {
                assert_eq!((name.as_ref(), value.as_ref()), (RETRY, "true"));
                continue;
            };
            let is_one = match parameter["schema"]["type"].as_str() {
                Some("string") => Uuid::parse_str(&value).is_ok(),
                Some("integer") => value.parse::<u64>().is_ok(),
                Some("boolean") => value.parse::<bool>().is_ok(),
                other => panic!("{name} is of the type {other:?}"),
            };
            assert!(is_one, "{name} is {value}");
        }

        for parameter in &self.parameters {
            if parameter["in"] != "header" || parameter["required"] != true {
                continue;
            }
            assert_eq!(parameter["name"], "User-Agent");
            assert!(request.user_agent.is_some());
        }
        assert!(self.parameter("header", TOKEN_TYPE).is_some());
        let schemes = &self.description.0["components"]["securitySchemes"];
        let credential = &schemes["ProgrammaticAccessToken"];
        assert_eq!(credential["scheme"], "bearer");
        assert!(request.has_authorization);
        let token_type = request.token_type.as_deref().expect("the type is sent");
        let said = credential["description"].as_str().expect("it is described");
        assert!(said.contains(&format!("`{TOKEN_TYPE}` to `{token_type}`")));

        let taken = &self.definition["requestBody"]["content"]["application/json"]["schema"];
        if taken.is_null() {
            assert!(request.body.is_empty());
            return;
        }
        let body: Json = serde_json::from_slice(&request.body).expect("the body is JSON");
        self.description.hold(taken, &body, "the body");
        // Of a bound value the description gives only an example.
        let example = &taken["properties"]["bindings"]["example"]["1"];
        let example = example.as_object().expect("the example is an object");
        let bindings = body["bindings"].as_object().expect("the values are bound");
        assert_eq!(bindings.len(), 7);
        for binding in bindings.values() {
            let binding = binding.as_object().expect("a bound value is an object");
            assert_eq!(binding.len(), example.len(), "{binding:?}");
            assert!(
                binding.keys().all(|name| example.contains_key(name)),
                "{binding:?}"
            );
            assert!(binding.values().all(Json::is_string), "{binding:?}");
        }
    }
}

fn handle() -> StatementHandle {
    StatementHandle::parse(HANDLE).expect("the handle is one")
}

/// A result nobody reads.
#[derive(Debug)]
struct Unread;

impl StatementOutput for Unread {
    fn read(_result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        Ok(Self)
    }

    fn read_part(&mut self, _rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        Ok(())
    }

    fn held_bytes(&self) -> u64 {
        0
    }
}

#[nervix_primitives::test]
async fn every_request_is_one_that_snowflake_describes() {
    let account = TestAccount::answering(vec![
        running(),
        running(),
        ScriptedReply::json(StatusCode::OK, result(&["ID"], &[cells(&["1"])], &[1])),
        ScriptedReply::json(StatusCode::OK, json!({"data": [["2"]]})),
        cancelling(),
    ])
    .await;
    let settings = account.settings();
    let executor = Executor::default();
    let api = account.api(&settings, &executor);
    let mut body = Vec::new();
    let request = StatementRequest {
        statement: &"SELECT ?, ?, ?, ?, ?, ?, ?",
        context: &StatementContext {
            database: "LAB".to_owned(),
            schema: "PUBLIC".to_owned(),
            warehouse: "COMPUTE_WH".to_owned(),
            role: "READINGS_WRITER".to_owned(),
        },
        bindings: &[
            Binding::Boolean(true),
            Binding::Integer(-1),
            Binding::Text("text"),
            Binding::Bytes(&[0xff]),
            Binding::Decimal("0.10".to_owned()),
            Binding::Double(0.1),
            Binding::Instant(1),
        ],
    };
    request.write_to(&mut body).expect("the body is written");
    let body = Bytes::from(body);
    let charge = executor
        .reserve(DataKind::Emitting, INLINE_JOB_BYTES)
        .await
        .expect("the node has the room");
    let mut room = AnswerRoom::new(charge);
    let mut time = AttemptTime::start(settings.timeout());
    for submission in [Submission::First, Submission::Again] {
        let question = StatementQuestion::Submission {
            id: Uuid::from_u128(7),
            submission,
            body: body.clone(),
        };
        let news = api.ask::<Unread>(&question, &mut room, &mut time).await;
        assert!(matches!(news, Ok(StatementNews::Running(_))), "{news:?}");
    }
    let question = StatementQuestion::Status(handle());
    let news = api.ask::<Unread>(&question, &mut room, &mut time).await;
    let Ok(StatementNews::Finished(statement)) = news else {
        panic!("the statement has finished: {news:?}");
    };
    api.complete(statement, &mut room, &mut time)
        .await
        .expect("the second part arrives");
    api.cancel(&handle(), &mut room, &mut time)
        .await
        .expect("the peer answers");

    let description = Description::published();
    let requests = account.requests();
    assert_eq!(requests.len(), 5);
    for request in &requests {
        description
            .operation(&request.method, &request.path)
            .hold(request);
    }
}

#[test]
fn every_answer_that_snowflake_describes_is_understood_and_no_other() {
    let description = Description::published();
    let statement = format!("/api/v2/statements/{HANDLE}");
    for status in 200..600 {
        let status = StatusCode::from_u16(status).expect("a status has three digits");

        for method in ["POST", "GET"] {
            let path = if method == "POST" {
                "/api/v2/statements"
            } else {
                statement.as_str()
            };
            let described = description.operation(method, path).answer(status);
            let (schema, body) = match described {
                Some(DescribedAnswer { schema, body }) => (Some(schema), body),
                None => (None, json!({})),
            };
            // A status is asked of the statement that the example names.
            let named = body["statementHandle"].as_str().unwrap_or(HANDLE);
            let named = StatementHandle::parse(named).expect("the handle is one");
            let question = if method == "POST" {
                Question::Submission
            } else {
                Question::Status(&named)
            };
            let body = body.to_string();
            let read = StatementAnswer::read(question, status, body.as_bytes());
            let error = read
                .as_ref()
                .err()
                .map(error_stack::Report::current_context);
            let is_understood = match schema {
                None => matches!(error, Some(AnswerError::Undocumented { .. })),
                Some(Some("ResultSet")) => matches!(read, Ok(StatementAnswer::Finished(_))),
                // The one status with this object that says the statement was ended.
                Some(Some("QueryStatus")) if status == StatusCode::REQUEST_TIMEOUT => {
                    matches!(read, Ok(StatementAnswer::Failed(_)))
                }
                Some(Some("QueryStatus")) => matches!(read, Ok(StatementAnswer::Running(_))),
                Some(Some("QueryFailureStatus")) => {
                    matches!(read, Ok(StatementAnswer::Failed(_)))
                }
                // Nothing is at the address of the statement.
                Some(None) if method == "GET" && status == StatusCode::NOT_FOUND => {
                    matches!(read, Ok(StatementAnswer::Unknown))
                }
                Some(None) if status.is_server_error() => {
                    matches!(error, Some(AnswerError::Unavailable { .. }))
                }
                Some(None) => matches!(error, Some(AnswerError::Refused { .. })),
                Some(Some(other)) => panic!("{method} answers {status} with the object {other}"),
            };
            assert!(is_understood, "{method} answers {status}: {read:?}");
        }

        let cancel = description.operation("POST", &format!("{statement}/cancel"));
        let described = cancel.answer(status);
        let body = match &described {
            Some(answer) => answer.body.to_string(),
            None => "{}".to_owned(),
        };
        let read = CancellationAnswer::read(status, body.as_bytes());
        let error = read
            .as_ref()
            .err()
            .map(error_stack::Report::current_context);
        let is_understood = match status {
            StatusCode::OK => matches!(read, Ok(CancellationAnswer::Requested)),
            StatusCode::UNPROCESSABLE_ENTITY => {
                matches!(read, Ok(CancellationAnswer::Refused(_)))
            }
            // The description names these two for every other request.
            StatusCode::UNSUPPORTED_MEDIA_TYPE | StatusCode::TOO_MANY_REQUESTS => {
                described.is_none() && matches!(error, Some(AnswerError::Refused { .. }))
            }
            _ => {
                let is_undocumented = matches!(error, Some(AnswerError::Undocumented { .. }));
                read.is_err() && is_undocumented == described.is_none()
            }
        };
        assert!(is_understood, "the cancellation answers {status}: {read:?}");
    }
}

#[test]
fn every_member_of_a_described_answer_is_read_as_its_example_says() {
    let description = Description::published();
    let mut answer = description.result();
    let read = |answer: &Json, take: &mut dyn FnMut(StatementResult<'_>)| {
        let body = answer.to_string();
        let read = StatementAnswer::read(Question::Submission, StatusCode::OK, body.as_bytes());
        match read {
            Ok(StatementAnswer::Finished(result)) => take(result),
            other => panic!("the statement has finished: {other:?}"),
        }
    };
    read(&answer, &mut |result| {
        assert_eq!(
            result.handle().as_str(),
            "536fad38-b564-4dc5-9892-a4543504df6c"
        );
        assert_eq!(
            result.columns(),
            ["ROWNUM", "ACCOUNT_ID", "ACCOUNT_NAME", "ADDRESS"]
        );
        assert_eq!(result.parts(), [4]);
        let mut rows = Vec::new();
        let read = result.first_rows().read(|cells| {
            for cell in cells {
                let text = cell.as_ref().expect("no cell of the example is missing");
                rows.push(text.0.clone().into_owned());
            }
        });
        read.expect("the rows are complete");
        assert_eq!(rows.len(), 16);
        assert_eq!(rows[..2], ["customer1", "1234 A Avenue"]);
        assert_eq!(rows[15], "2019-08-13 01:54:32.000");
    });

    // The statistics of the example are read too: they contradict what an insert returns until they
    // agree with it.
    answer["data"] = json!([["12"]]);
    answer["resultSetMetaData"]["numRows"] = json!(1);
    answer["resultSetMetaData"]["partitionInfo"][0]["rowCount"] = json!(1);
    answer["resultSetMetaData"]["rowType"] = json!([{"name": "number of rows inserted"}]);
    read(&answer, &mut |result| {
        assert!(result.inserted_rows().is_err())
    });
    for name in [
        "numRowsUpdated",
        "numRowsDeleted",
        "numDuplicateRowsUpdated",
    ] {
        assert!(answer["stats"][name].is_u64(), "{name} is described");
        answer["stats"][name] = json!(0);
    }
    read(&answer, &mut |result| {
        assert_eq!(result.inserted_rows().expect("the count is exact"), 12);
    });
    answer["stats"]["numRowsInserted"] = json!(11);
    read(&answer, &mut |result| {
        assert!(result.inserted_rows().is_err())
    });

    let failure = description.example(&json!({"$ref": "#/components/schemas/QueryFailureStatus"}));
    let failure = failure.to_string();
    let read = StatementAnswer::read(
        Question::Submission,
        StatusCode::UNPROCESSABLE_ENTITY,
        failure.as_bytes(),
    );
    let Ok(StatementAnswer::Failed(codes)) = read else {
        panic!("the statement failed: {read:?}");
    };
    assert_eq!(codes.to_string(), "000123 (42601)");
}
