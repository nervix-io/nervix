//! What Snowflake answers, read into what it says about a statement.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** What each HTTP status and body of the API means: a finished statement with the first
//!   part of its result, one that still runs, one that failed, and a refused or unreadable request.
//!   The specification is "Handling responses" and "Reference" of the Snowflake SQL API, version 2,
//!   with the `ResultSet`, `QueryStatus`, `QueryFailureStatus` and `CancelStatus` objects of its
//!   OpenAPI description.
//! - **Depends on.** `serde` and `serde_json` for the API's JSON, and `http` for the status.
//! - **Must not know.** How an answer arrived, which statement was sent, or what a failure means
//!   for a row.
//!
//! An answer the API does not document is a typed error and never a success. No error, and nothing
//! this module returns, holds the `message` of an answer, because it can quote a row's values.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the answers of the Snowflake SQL API")
)]

use std::{borrow::Cow, fmt, marker::PhantomData};

use error_stack::Report;
use http::StatusCode;
use meticulous::OptionExt as _;
use serde::{
    Deserialize, Deserializer,
    de::{
        DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer,
    },
};
use serde_json::value::RawValue;
use thiserror::Error;

/// The only result format of the API's version 2.
const RESULT_FORMAT: &str = "jsonv2";
/// The code of an answer that leaves out some of its result.
const INCOMPLETE_RESULT: &str = "391908";
/// The code of an answer about a statement Snowflake does not have.
const UNKNOWN_STATEMENT: &str = "000709";
/// The code and the SQLSTATE of a statement that was cancelled.
const CANCELLED_STATEMENT: &str = "000604";
const CANCELLED_SQL_STATE: &str = "57014";
/// The most columns a result can have here. This connector reads the results of its own statements
/// only, and the widest is that of `DESCRIBE TABLE`, which documents thirteen.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds the results of this connector's own statements, whose columns Snowflake \
                  documents"
    )
)]
const MAX_COLUMNS: usize = 64;
/// The longest statement handle taken, which leaves room beyond the 36 characters of the UUID the
/// API documents.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds an identifier the SQL API documents as a UUID of 36 characters"
    )
)]
const MAX_HANDLE_BYTES: usize = 128;
/// The longest code kept. Snowflake's own codes have six digits and an SQLSTATE five characters.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds codes the SQL API documents with five and six characters"
    )
)]
const MAX_CODE_BYTES: usize = 16;

/// The name Snowflake gives a statement it accepted.
///
/// The API documents a UUID, and this takes any short text of letters, digits and hyphens: a
/// statement that Snowflake names differently must still be asked about, and such a text stands in
/// an address as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StatementHandle(String);

impl StatementHandle {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let allowed = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'-';
        if text.is_empty() || text.len() > MAX_HANDLE_BYTES || !text.bytes().all(allowed) {
            return None;
        }
        Some(Self(text.to_owned()))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// The codes an answer gives for its outcome. Neither can hold a value of a row: anything but a
/// few letters and digits is left out.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OutcomeCodes {
    /// Snowflake's own code, such as `002003`.
    pub(crate) code: Option<String>,
    /// The SQLSTATE, such as `42S02`.
    pub(crate) sql_state: Option<String>,
}

impl fmt::Display for OutcomeCodes {
    /// As Snowflake writes them beside an error: its own code, then the SQLSTATE in parentheses.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.code, &self.sql_state) {
            (Some(code), Some(sql_state)) => write!(formatter, "{code} ({sql_state})"),
            (Some(code), None) => formatter.write_str(code),
            (None, Some(sql_state)) => write!(formatter, "SQLSTATE {sql_state}"),
            (None, None) => formatter.write_str("no code"),
        }
    }
}

impl OutcomeCodes {
    fn of(status: &StatusText<'_>) -> Self {
        Self {
            code: Self::kept(status.code.as_ref()),
            sql_state: Self::kept(status.sql_state.as_ref()),
        }
    }

    /// Whether they say that the statement was cancelled, by whoever asked for that.
    pub(crate) fn say_cancelled(&self) -> bool {
        self.code.as_deref() == Some(CANCELLED_STATEMENT)
            || self.sql_state.as_deref() == Some(CANCELLED_SQL_STATE)
    }

    /// The codes in the body of a refused request, for which the API documents no object but says
    /// that it may hold them.
    fn beside_a_refusal(body: &[u8]) -> Self {
        match Object::<StatusText<'_>>::read(body) {
            Ok(status) => Self::of(&status),
            Err(_) => Self::default(),
        }
    }

    fn kept(code: Option<&Text<'_>>) -> Option<String> {
        let code: &str = &code?.0;
        let is_code = !code.is_empty()
            && code.len() <= MAX_CODE_BYTES
            && code.bytes().all(|byte| byte.is_ascii_alphanumeric());
        is_code.then(|| code.to_owned())
    }
}

/// How an answer contradicts itself or the request it answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum Contradiction {
    #[error("it names no statement")]
    NoStatement,
    #[error("it names another statement than the one asked about")]
    OtherStatement,
    #[error("it does not describe its result")]
    NoDescription,
    #[error("its result has another format than jsonv2")]
    Format,
    #[error("it says that its result is incomplete")]
    Incomplete,
    #[error("its result holds another number of rows than it states")]
    Rows,
    #[error("it lacks a part of the result it states")]
    Part,
    #[error("it does not state how many rows were written")]
    Count,
    #[error("its result lacks a column the statement asks for")]
    Column,
    #[error("its result holds a value of another form than its column has")]
    Value,
    #[error("its result does not say how the parameter it was asked for is set")]
    Parameter,
}

/// Why an answer says nothing certain about a statement.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum AnswerError {
    /// Snowflake did not take this request. That says nothing about an earlier request for the
    /// same statement.
    #[error("the request was refused: HTTP status {status}, {codes}")]
    Refused {
        status: StatusCode,
        codes: OutcomeCodes,
    },
    #[error("the request was not processed: HTTP status {status}, {codes}")]
    Unavailable {
        status: StatusCode,
        codes: OutcomeCodes,
    },
    #[error("the SQL API documents no answer with HTTP status {status} for this request")]
    Undocumented { status: StatusCode },
    /// The place is all that is said of the body, because a decoder's own words can quote it.
    #[error("the answer is not the documented JSON, as line {line}, column {column} shows")]
    Malformed { line: usize, column: usize },
    #[error("the answer contradicts itself: {0}")]
    Contradictory(Contradiction),
}

impl AnswerError {
    fn undecodable(error: &serde_json::Error) -> Report<Self> {
        Report::new(Self::Malformed {
            line: error.line(),
            column: error.column(),
        })
    }

    fn contradictory(contradiction: Contradiction) -> Report<Self> {
        Report::new(Self::Contradictory(contradiction))
    }

    /// What a status means that says nothing about the statement itself.
    fn without_outcome(status: StatusCode, body: &[u8]) -> Report<Self> {
        let codes = || OutcomeCodes::beside_a_refusal(body);
        Report::new(match status {
            StatusCode::BAD_REQUEST
            | StatusCode::UNAUTHORIZED
            | StatusCode::FORBIDDEN
            | StatusCode::NOT_FOUND
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::UNSUPPORTED_MEDIA_TYPE
            | StatusCode::TOO_MANY_REQUESTS => Self::Refused {
                status,
                codes: codes(),
            },
            StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => Self::Unavailable {
                status,
                codes: codes(),
            },
            _ => Self::Undocumented { status },
        })
    }
}

/// A text of an answer, which borrows from the body where it holds no escape.
#[derive(Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct Text<'a>(#[serde(borrow)] pub(crate) Cow<'a, str>);

/// A JSON object that is read as `T`. A derived reader alone takes an array of the members' values
/// for the object too, which no answer of the API is.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct Members<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for Members<T> {
            type Value = Object<T>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                members: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(members)).map(Object)
            }
        }

        deserializer.deserialize_map(Members(PhantomData))
    }
}

impl<T> Object<T> {
    fn read<'a>(body: &'a [u8]) -> error_stack::Result<T, AnswerError>
    where
        T: Deserialize<'a>,
    {
        match serde_json::from_slice(body) {
            Ok(Self(object)) => Ok(object),
            Err(error) => Err(AnswerError::undecodable(&error)),
        }
    }
}

/// The `QueryStatus`, `QueryFailureStatus` and `CancelStatus` objects, which differ only in the
/// members they require.
#[derive(Deserialize)]
struct StatusText<'a> {
    #[serde(borrow)]
    code: Option<Text<'a>>,
    #[serde(borrow, rename = "sqlState")]
    sql_state: Option<Text<'a>>,
    #[serde(borrow, rename = "statementHandle")]
    handle: Option<Text<'a>>,
}

/// The `ResultSet` object. Its rows stay unread until its description says what they are, in
/// whichever order the answer writes the two.
#[derive(Deserialize)]
struct ResultText<'a> {
    #[serde(borrow)]
    code: Option<Text<'a>>,
    #[serde(borrow, rename = "statementHandle")]
    handle: Option<Text<'a>>,
    #[serde(borrow, rename = "resultSetMetaData")]
    description: Option<Object<DescriptionText<'a>>>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    stats: Option<Object<ChangedRows>>,
}

#[derive(Deserialize)]
struct DescriptionText<'a> {
    #[serde(borrow)]
    format: Option<Text<'a>>,
    #[serde(rename = "numRows")]
    rows: Option<u64>,
    #[serde(borrow, default, rename = "rowType", deserialize_with = "columns")]
    columns: Vec<ColumnText<'a>>,
    #[serde(rename = "partitionInfo")]
    parts: Option<Vec<Object<PartText>>>,
}

#[derive(Deserialize)]
struct ColumnText<'a> {
    #[serde(borrow)]
    name: Text<'a>,
}

#[derive(Deserialize)]
struct PartText {
    #[serde(rename = "rowCount")]
    rows: u64,
}

/// A further part of a result, which holds rows without a description.
#[derive(Deserialize)]
struct FurtherPartText<'a> {
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

/// The rows a statement changed, by the statistics an answer may hold.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
struct ChangedRows {
    #[serde(rename = "numRowsInserted")]
    inserted: Option<u64>,
    #[serde(rename = "numRowsUpdated")]
    updated: Option<u64>,
    #[serde(rename = "numRowsDeleted")]
    deleted: Option<u64>,
    #[serde(rename = "numDuplicateRowsUpdated")]
    duplicates_updated: Option<u64>,
}

/// The described columns of a result, of which there are at most [`MAX_COLUMNS`].
fn columns<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<ColumnText<'de>>, D::Error> {
    struct Columns;

    impl<'de> Visitor<'de> for Columns {
        type Value = Vec<ColumnText<'de>>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "at most {MAX_COLUMNS} columns")
        }

        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut described: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut columns = Vec::new();
            while let Some(Object(column)) = described.next_element()? {
                columns.push(column);
                if columns.len() > MAX_COLUMNS {
                    return Err(A::Error::invalid_length(columns.len(), &self));
                }
            }
            Ok(columns)
        }
    }

    deserializer.deserialize_seq(Columns)
}

/// What a request asks about a statement.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Question<'a> {
    /// It submits the statement, for the first time or again.
    Submission,
    /// It asks for the status of the statement with this handle.
    Status(&'a StatementHandle),
}

impl Question<'_> {
    /// The statement `handle` names, which must be the one this asks about.
    fn answered(
        self,
        handle: Option<&Text<'_>>,
    ) -> error_stack::Result<StatementHandle, AnswerError> {
        let named = handle.and_then(|handle| StatementHandle::parse(&handle.0));
        let Some(named) = named else {
            return Err(AnswerError::contradictory(Contradiction::NoStatement));
        };
        match self {
            Self::Status(asked) if *asked != named => {
                Err(AnswerError::contradictory(Contradiction::OtherStatement))
            }
            Self::Status(_) | Self::Submission => Ok(named),
        }
    }
}

/// What Snowflake says about a statement.
#[derive(Debug)]
pub(crate) enum StatementAnswer<'a> {
    /// It has finished, and this is the first part of its result.
    Finished(StatementResult<'a>),
    /// Snowflake has it and has not finished it.
    Running(StatementHandle),
    /// It failed or was ended, and as a single statement that commits itself it changed nothing.
    Failed(OutcomeCodes),
    /// Snowflake has no statement with the handle asked about, or no longer has it. That says
    /// nothing about what became of the statement.
    Unknown,
}

impl<'a> StatementAnswer<'a> {
    /// Reads the answer to `question` from its status and its complete body.
    pub(crate) fn read(
        question: Question<'_>,
        status: StatusCode,
        body: &'a [u8],
    ) -> error_stack::Result<Self, AnswerError> {
        match status {
            StatusCode::OK => StatementResult::read(question, body).map(Self::Finished),
            StatusCode::ACCEPTED => {
                let status: StatusText<'_> = Object::read(body)?;
                question.answered(status.handle.as_ref()).map(Self::Running)
            }
            // A statement that names itself while it is throttled is one Snowflake has.
            StatusCode::TOO_MANY_REQUESTS => match Object::read(body) {
                Ok(StatusText {
                    handle: Some(handle),
                    ..
                }) => question.answered(Some(&handle)).map(Self::Running),
                Ok(_) | Err(_) => Err(AnswerError::without_outcome(status, body)),
            },
            StatusCode::UNPROCESSABLE_ENTITY => Self::failure(question, status, body),
            // The API ends a statement that outlasts its timeout, and documents this status for
            // the request that submitted it.
            StatusCode::REQUEST_TIMEOUT if matches!(question, Question::Submission) => {
                Self::failure(question, status, body)
            }
            // Nothing is at the address of the statement, where submitting it found the API.
            StatusCode::NOT_FOUND if matches!(question, Question::Status(_)) => Ok(Self::Unknown),
            _ => Err(AnswerError::without_outcome(status, body)),
        }
    }

    /// The API documents that the answer about a failed statement names it. One that names none
    /// refuses the request before there was a statement, which says nothing about an earlier
    /// request for the same one. A failure that names another statement than the one asked about
    /// proves nothing about this one, and a code can say that Snowflake does not have it.
    fn failure(
        question: Question<'_>,
        status: StatusCode,
        body: &[u8],
    ) -> error_stack::Result<Self, AnswerError> {
        let text: StatusText<'_> = Object::read(body)?;
        let names_statement = text.handle.is_some();
        if names_statement {
            question.answered(text.handle.as_ref())?;
        }
        let codes = OutcomeCodes::of(&text);
        if codes.code.as_deref() == Some(UNKNOWN_STATEMENT) {
            return Ok(Self::Unknown);
        }
        if !names_statement {
            return Err(Report::new(AnswerError::Refused { status, codes }));
        }
        Ok(Self::Failed(codes))
    }
}

/// What Snowflake answers to a request to end a statement. Neither answer says what became of the
/// statement, which only its status does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CancellationAnswer {
    Requested,
    /// Snowflake has no such statement to end, or it has ended already.
    Refused(OutcomeCodes),
}

impl CancellationAnswer {
    pub(crate) fn read(status: StatusCode, body: &[u8]) -> error_stack::Result<Self, AnswerError> {
        match status {
            StatusCode::OK => Ok(Self::Requested),
            StatusCode::UNPROCESSABLE_ENTITY => {
                Ok(Self::Refused(OutcomeCodes::beside_a_refusal(body)))
            }
            _ => Err(AnswerError::without_outcome(status, body)),
        }
    }
}

/// The complete description of a finished statement's result, and the rows of its first part.
#[derive(Debug)]
pub(crate) struct StatementResult<'a> {
    handle: StatementHandle,
    columns: Vec<Cow<'a, str>>,
    /// How many rows each part holds, in order. A result without rows can have no part.
    parts: Vec<u64>,
    first_rows: ResultRows<'a>,
    changed: ChangedRows,
}

impl<'a> StatementResult<'a> {
    /// Reads the answer that says a statement has finished. Where it names the statement and says
    /// nothing clear about its result, the statement's handle is attached to the failure: its status
    /// still tells what became of it.
    fn read(question: Question<'_>, body: &'a [u8]) -> error_stack::Result<Self, AnswerError> {
        let text: ResultText<'a> = Object::read(body)?;
        let handle = question.answered(text.handle.as_ref())?;
        match Self::described(handle.clone(), text) {
            Ok(result) => Ok(result),
            Err(unclear) => Err(unclear.attach(handle)),
        }
    }

    /// The result of the statement `handle` names, as `text` describes it.
    fn described(
        handle: StatementHandle,
        text: ResultText<'a>,
    ) -> error_stack::Result<Self, AnswerError> {
        let ResultText {
            code,
            handle: _,
            description,
            data,
            stats,
        } = text;
        let contradictory = |contradiction| Err(AnswerError::contradictory(contradiction));
        if code.is_some_and(|code| code.0 == INCOMPLETE_RESULT) {
            return contradictory(Contradiction::Incomplete);
        }
        let (Some(Object(description)), Some(first_part)) = (description, data) else {
            return contradictory(Contradiction::NoDescription);
        };
        let DescriptionText {
            format,
            rows: Some(rows),
            columns,
            parts: Some(parts),
        } = description
        else {
            return contradictory(Contradiction::NoDescription);
        };
        if columns.is_empty() {
            return contradictory(Contradiction::NoDescription);
        }
        if format.is_none_or(|format| format.0 != RESULT_FORMAT) {
            return contradictory(Contradiction::Format);
        }
        let mut in_parts = 0_u64;
        for Object(part) in &parts {
            // A total past the integer's range is no total the answer can state either.
            let Some(sum) = in_parts.checked_add(part.rows) else {
                return contradictory(Contradiction::Rows);
            };
            in_parts = sum;
        }
        if in_parts != rows {
            return contradictory(Contradiction::Rows);
        }
        let parts: Vec<u64> = parts.into_iter().map(|Object(part)| part.rows).collect();
        Ok(Self {
            handle,
            first_rows: ResultRows {
                data: first_part,
                columns: columns.len(),
                rows: parts.first().copied().unwrap_or(0),
            },
            columns: columns.into_iter().map(|column| column.name.0).collect(),
            parts,
            changed: match stats {
                Some(Object(changed)) => changed,
                None => ChangedRows::default(),
            },
        })
    }

    pub(crate) fn handle(&self) -> &StatementHandle {
        &self.handle
    }

    /// The names of the result's columns, in order.
    pub(crate) fn columns(&self) -> &[Cow<'a, str>] {
        &self.columns
    }

    /// How many rows each part holds, in order. The first is in this answer.
    pub(crate) fn parts(&self) -> &[u64] {
        &self.parts
    }

    /// The rows of the first part.
    pub(crate) fn first_rows(&self) -> ResultRows<'a> {
        self.first_rows
    }

    /// How many rows the insert added that this is the result of: the one value of its one row,
    /// which any statistics the answer holds must agree with.
    pub(crate) fn inserted_rows(&self) -> error_stack::Result<u64, AnswerError> {
        let no_count = || AnswerError::contradictory(Contradiction::Count);
        if self.columns.len() != 1 || self.parts != [1] {
            return Err(no_count());
        }
        let mut count = None;
        self.first_rows().read(|cells| {
            if let [Some(Text(digits))] = cells
                && digits.bytes().all(|byte| byte.is_ascii_digit())
            {
                count = digits.parse::<u64>().ok();
            }
        })?;
        let Some(count) = count else {
            return Err(no_count());
        };
        let ChangedRows {
            inserted,
            updated,
            deleted,
            duplicates_updated,
        } = self.changed;
        let agrees = |stated: Option<u64>, rows: u64| stated.is_none_or(|stated| stated == rows);
        if agrees(inserted, count)
            && agrees(updated, 0)
            && agrees(deleted, 0)
            && agrees(duplicates_updated, 0)
        {
            Ok(count)
        } else {
            Err(no_count())
        }
    }
}

/// The rows of one part of a result, still as the answer wrote them.
#[derive(Clone, Copy)]
pub(crate) struct ResultRows<'a> {
    data: &'a RawValue,
    columns: usize,
    rows: u64,
}

impl fmt::Debug for ResultRows<'_> {
    /// Says how many cells there are and shows none, because they can hold the values of a table.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResultRows")
            .field("columns", &self.columns)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl<'a> ResultRows<'a> {
    /// The rows of a further part, from the status and the body of the answer that holds it. The
    /// result's own description says how many `columns` and `rows` it has.
    pub(crate) fn of_further_part(
        status: StatusCode,
        body: &'a [u8],
        columns: usize,
        rows: u64,
    ) -> error_stack::Result<Self, AnswerError> {
        if status != StatusCode::OK {
            return Err(AnswerError::without_outcome(status, body));
        }
        let FurtherPartText { data } = Object::read(body)?;
        match data {
            Some(data) => Ok(Self {
                data,
                columns,
                rows,
            }),
            None => Err(AnswerError::contradictory(Contradiction::Part)),
        }
    }

    /// Hands the cells of each row to `take`, in order, and holds one row at a time. A missing
    /// value is `None`. Every row has as many cells as the result has columns, and there are
    /// exactly as many rows as the result states, or this fails.
    pub(crate) fn read(
        self,
        take: impl FnMut(&[Option<Text<'a>>]),
    ) -> error_stack::Result<(), AnswerError> {
        let mut deserializer = serde_json::Deserializer::from_str(self.data.get());
        let read = deserializer
            .deserialize_seq(RowsVisitor {
                columns: self.columns,
                take,
            })
            .map_err(|error| AnswerError::undecodable(&error))?;
        if read == self.rows {
            Ok(())
        } else {
            Err(AnswerError::contradictory(Contradiction::Rows))
        }
    }
}

struct RowsVisitor<F> {
    columns: usize,
    take: F,
}

impl<'de, F: FnMut(&[Option<Text<'de>>])> Visitor<'de> for RowsVisitor<F> {
    /// How many rows there were.
    type Value = u64;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "rows of {} cells", self.columns)
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut rows: A) -> std::result::Result<u64, A::Error> {
        let mut cells = Vec::with_capacity(self.columns);
        let mut read = 0_u64;
        while let Some(()) = rows.next_element_seed(RowSeed {
            columns: self.columns,
            cells: &mut cells,
        })? {
            (self.take)(&cells);
            cells.clear();
            read = read
                .checked_add(1)
                .assured("every row takes some of a body that is held in memory");
        }
        Ok(read)
    }
}

/// Reads the cells of one row into a buffer that every row of a part shares.
struct RowSeed<'r, 'a> {
    columns: usize,
    cells: &'r mut Vec<Option<Text<'a>>>,
}

impl<'de> DeserializeSeed<'de> for RowSeed<'_, 'de> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for RowSeed<'_, 'de> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "a row of {} cells", self.columns)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut row: A) -> std::result::Result<(), A::Error> {
        while let Some(cell) = row.next_element()? {
            self.cells.push(cell);
            if self.cells.len() > self.columns {
                return Err(A::Error::invalid_length(self.cells.len(), &self));
            }
        }
        if self.cells.len() == self.columns {
            Ok(())
        } else {
            Err(A::Error::invalid_length(self.cells.len(), &self))
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "answer_tests.rs"]
mod tests;
