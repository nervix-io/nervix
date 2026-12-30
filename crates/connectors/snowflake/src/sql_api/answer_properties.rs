//! Outside the layer order: whatever Snowflake answers, and however it writes it, is read as
//! exactly what it says, and a broken answer is never read as more than that.

use std::{borrow::Cow, collections::BTreeMap, iter::Cycle, slice::Iter};

use http::StatusCode;
use nervix_arbitrary::Entropy;
use serde::Deserialize;
use serde_json::{Value as Json, json, value::RawValue};

use super::{
    AnswerError, CancellationAnswer, Contradiction, OutcomeCodes, Question, ResultRows,
    StatementAnswer, StatementHandle, StatementResult, Text,
};
use crate::test_account::Cells;

/// The statement a request asks about, and another one.
const ASKED: &str = "01b8f2a1-0000-1111-2222-333344445555";
const OTHER: &str = "01b8f2a1-0000-1111-2222-333344445556";
/// Stands in the texts of every answer. No error may show it.
const SECRET: &str = "secret-of-a-row";
/// Members the API does not document, or documents at another place.
const UNKNOWN_MEMBERS: [&str; 6] = [
    r#""requestId":"secret-of-a-row""#,
    r#""StatementHandle":"secret-of-a-row""#,
    r#""":[{"statementHandle":null,"data":[[1.5e-3]]},true]"#,
    r#""code ":{"code":{"code":[]}}"#,
    r#""data\n":-0.0E+10"#,
    r#""Message":"\ud83d\uDE00\\\"""#,
];
const PIECES: [&str; 16] = [
    "a", "Z", "0", " ", "\"", "\\", "/", "\n", "\t", "\0", "\u{1F}", "\u{7F}", "é", "中文", "🎉",
    SECRET,
];

/// Writes a JSON text in one of the many forms that mean the same.
struct Writer<'a> {
    /// Chooses the form, over and over. An empty one chooses the plainest.
    style: Cycle<Iter<'a, u8>>,
    text: String,
}

impl<'a> Writer<'a> {
    fn written(value: &Json, style: &'a [u8]) -> String {
        let mut writer = Self {
            style: style.iter().cycle(),
            text: String::new(),
        };
        writer.value(value);
        writer.text
    }

    fn choice(&mut self, choices: usize) -> usize {
        match self.style.next() {
            Some(byte) => usize::from(*byte) % choices,
            None => 0,
        }
    }

    fn blank(&mut self) {
        let blanks = ["", "", "", "", " ", "\n", "\t", "\r\n    "];
        let blank = blanks[self.choice(blanks.len())];
        self.text.push_str(blank);
    }

    fn value(&mut self, value: &Json) {
        self.blank();
        match value {
            Json::Object(members) => {
                let mut members: Vec<_> = members.iter().collect();
                self.text.push('{');
                while !members.is_empty() {
                    let next = self.choice(members.len());
                    let (name, value) = members.swap_remove(next);
                    self.blank();
                    self.string(name);
                    self.blank();
                    self.text.push(':');
                    self.value(value);
                    let unknown = self.choice(32);
                    if let Some(member) = UNKNOWN_MEMBERS.get(unknown.wrapping_sub(1)) {
                        self.text.push(',');
                        self.text.push_str(member);
                    }
                    if !members.is_empty() {
                        self.text.push(',');
                    }
                }
                self.text.push('}');
            }
            Json::Array(elements) => {
                self.text.push('[');
                for (position, element) in elements.iter().enumerate() {
                    if position > 0 {
                        self.text.push(',');
                    }
                    self.value(element);
                }
                self.text.push(']');
            }
            Json::String(text) => self.string(text),
            Json::Null | Json::Bool(_) | Json::Number(_) => self.text.push_str(&value.to_string()),
        }
        self.blank();
    }

    fn string(&mut self, text: &str) {
        self.text.push('"');
        for character in text.chars() {
            let short = match character {
                '"' => Some(r#"\""#),
                '\\' => Some(r"\\"),
                '/' => Some(r"\/"),
                '\n' => Some(r"\n"),
                '\t' => Some(r"\t"),
                _ => None,
            };
            let is_plain = character >= ' ' && !matches!(character, '"' | '\\');
            match (self.choice(8), short) {
                (1, _) => self.units(character),
                (2, Some(short)) => self.text.push_str(short),
                _ if is_plain => self.text.push(character),
                (_, Some(short)) => self.text.push_str(short),
                (_, None) => self.units(character),
            }
        }
        self.text.push('"');
    }

    /// Writes `character` as the numbers of its UTF-16 code units.
    fn units(&mut self, character: char) {
        for unit in character.encode_utf16(&mut [0; 2]) {
            let escape = match self.choice(2) {
                0 => format!("\\u{unit:04x}"),
                _ => format!("\\u{unit:04X}"),
            };
            self.text.push_str(&escape);
        }
    }
}

/// What an answer says of a statement. What it leaves out is `None`.
struct Said {
    status: u16,
    handle: Option<String>,
    code: Option<String>,
    sql_state: Option<String>,
    /// Its result, which only the answer about a finished statement holds.
    result: SaidResult,
    /// Whether it writes `null` for what it leaves out.
    writes_nulls: bool,
    /// Whether the answer about a finished statement holds the result. The API documents no answer
    /// without one, and the local service gives it for a failure that is asked about again.
    holds_result: bool,
}

struct SaidResult {
    columns: Vec<String>,
    /// The rows of each part.
    parts: Vec<Vec<Cells>>,
    stats: SaidStats,
}

/// The rows a statement changed.
struct SaidStats {
    inserted: Option<u64>,
    updated: Option<u64>,
    deleted: Option<u64>,
    duplicates_updated: Option<u64>,
}

fn text(entropy: &mut Entropy<'_>) -> String {
    let mut text = String::new();
    for _ in 0..entropy.count(4) {
        text.push_str(entropy.pick(PIECES));
    }
    text
}

fn cell(entropy: &mut Entropy<'_>) -> Option<String> {
    (entropy.byte() % 4 != 0).then(|| text(entropy))
}

impl Said {
    fn generated(entropy: &mut Entropy<'_>) -> Self {
        let documented = [
            200, 200, 200, 200, 200, 200, 200, 202, 202, 408, 422, 422, 422, 429, 429, 400, 401,
            403, 404, 405, 415, 500, 503, 504,
        ];
        let status = match entropy.byte() % 16 {
            1 => 100 + entropy.up_to(899),
            _ => entropy.pick(documented),
        };
        let handle = match entropy.byte() % 24 {
            1 | 7..=9 => None,
            2 => Some(OTHER.to_owned()),
            3 => Some(String::new()),
            4 => Some(format!("{ASKED}/")),
            5 => Some("0".repeat(128)),
            6 => Some("0".repeat(129)),
            _ => Some(ASKED.to_owned()),
        };
        Self {
            status: u16::try_from(status).expect("a status has three digits"),
            handle,
            code: Self::code(entropy),
            sql_state: Self::code(entropy),
            result: SaidResult::generated(entropy),
            writes_nulls: entropy.flag(),
            holds_result: entropy.byte() % 8 != 1,
        }
    }

    fn code(entropy: &mut Entropy<'_>) -> Option<String> {
        let code = match entropy.byte() % 24 {
            0 => return None,
            1 | 2 => "000709",
            3 => "391908",
            4 => "000604",
            5 => "57014",
            6 => "",
            7 => "A1b2C3d4E5f6G7h8",
            8 => "A1b2C3d4E5f6G7h8i",
            9 => SECRET,
            10 => return Some(text(entropy)),
            _ => "090001",
        };
        Some(code.to_owned())
    }

    /// The answer as a value, before anything decides how its text is written.
    fn document(&self) -> Json {
        let mut document = json!({
            "code": self.code,
            "sqlState": self.sql_state,
            "message": SECRET,
            "statementHandle": self.handle,
            "createdOn": 1_620_151_693_299_i64,
            "statementStatusUrl": format!("/api/v2/statements/{SECRET}?requestId=1"),
        });
        if self.status == 200 && self.holds_result {
            self.result.describe(&mut document);
        }
        if !self.writes_nulls {
            Self::leave_out(&mut document);
        }
        document
    }

    /// Removes the members of an object that say nothing.
    fn leave_out(object: &mut Json) {
        let members = object.as_object_mut().expect("an answer is an object");
        members.retain(|_, value| !value.is_null());
    }

    /// What a request learns from the answer, by "Handling responses" and the reference of the SQL
    /// API: one that submitted the statement, or one that asked about [`ASKED`].
    fn meaning(&self, asks_status: bool) -> Result<Learned, AnswerError> {
        let status = self.status();
        let codes = self.codes();
        match self.status {
            200 => {
                let handle = self.statement(asks_status)?;
                if self.code.as_deref() == Some("391908") {
                    return Err(AnswerError::Contradictory(Contradiction::Incomplete));
                }
                if !self.holds_result {
                    return Err(AnswerError::Contradictory(Contradiction::NoDescription));
                }
                Ok(Learned::Finished {
                    handle,
                    result: self.result.learned(),
                })
            }
            202 => self.statement(asks_status).map(Learned::Running),
            429 if self.handle.is_some() => self.statement(asks_status).map(Learned::Running),
            404 if asks_status => Ok(Learned::Unknown),
            422 => self.failure(asks_status),
            408 if !asks_status => self.failure(asks_status),
            400 | 401 | 403 | 404 | 405 | 415 | 429 => Err(AnswerError::Refused { status, codes }),
            500 | 503 | 504 => Err(AnswerError::Unavailable { status, codes }),
            _ => Err(AnswerError::Undocumented { status }),
        }
    }

    /// The statement that can still be asked about after the answer turned out to be `error`: the
    /// one it names where only what it says of the result is at fault.
    fn unclear(&self, error: AnswerError) -> Unclear {
        let statement = match &error {
            AnswerError::Contradictory(
                Contradiction::Incomplete | Contradiction::NoDescription,
            ) => self.handle.clone(),
            _ => None,
        };
        Unclear { error, statement }
    }

    /// What a request to end the statement learns from the answer.
    fn meaning_for_cancellation(&self) -> Result<CancellationAnswer, AnswerError> {
        let status = self.status();
        let codes = self.codes();
        match self.status {
            200 => Ok(CancellationAnswer::Requested),
            422 => Ok(CancellationAnswer::Refused(codes)),
            400 | 401 | 403 | 404 | 405 | 415 | 429 => Err(AnswerError::Refused { status, codes }),
            500 | 503 | 504 => Err(AnswerError::Unavailable { status, codes }),
            _ => Err(AnswerError::Undocumented { status }),
        }
    }

    /// A failure names its statement. Without one there was none, and the request was refused.
    fn failure(&self, asks_status: bool) -> Result<Learned, AnswerError> {
        if self.handle.is_some() {
            self.statement(asks_status)?;
        }
        if self.code.as_deref() == Some("000709") {
            return Ok(Learned::Unknown);
        }
        let codes = self.codes();
        if self.handle.is_none() {
            let status = self.status();
            return Err(AnswerError::Refused { status, codes });
        }
        Ok(Learned::Failed(codes))
    }

    /// The statement the answer names, which must be the one that was asked about.
    fn statement(&self, asks_status: bool) -> Result<String, AnswerError> {
        let is_handle = |handle: &str| {
            (1..=128).contains(&handle.len())
                && handle
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-')
        };
        match self.handle.as_deref() {
            Some(handle) if is_handle(handle) => {
                if asks_status && handle != ASKED {
                    return Err(AnswerError::Contradictory(Contradiction::OtherStatement));
                }
                Ok(handle.to_owned())
            }
            _ => Err(AnswerError::Contradictory(Contradiction::NoStatement)),
        }
    }

    fn status(&self) -> StatusCode {
        StatusCode::from_u16(self.status).expect("a status has three digits")
    }

    fn codes(&self) -> OutcomeCodes {
        OutcomeCodes {
            code: kept(self.code.as_deref()),
            sql_state: kept(self.sql_state.as_deref()),
        }
    }
}

/// `code` where it is one: up to sixteen letters and digits.
fn kept(code: Option<&str>) -> Option<String> {
    let code = code?;
    let is_code = (1..=16).contains(&code.len())
        && code
            .chars()
            .all(|character| character.is_ascii_alphanumeric());
    is_code.then(|| code.to_owned())
}

impl SaidResult {
    fn generated(entropy: &mut Entropy<'_>) -> Self {
        // Every other result is that of an insert, or nearly.
        let count = match entropy.byte() % 16 {
            0 => Some("0"),
            1 => Some("007"),
            2 => Some("18446744073709551615"),
            3 => Some("18446744073709551616"),
            4 => entropy.pick([
                None,
                Some(""),
                Some("-1"),
                Some("+1"),
                Some("1.0"),
                Some("٣"),
            ]),
            5 => entropy.pick([
                Some(" 1"),
                Some("1 "),
                Some("1e0"),
                Some("0x1"),
                Some("1_0"),
            ]),
            6..11 => Some("2"),
            _ => return Self::with_any_rows(entropy),
        };
        let count = count.map(ToOwned::to_owned);
        let stated = match &count {
            Some(digits) => digits.parse().unwrap_or(1),
            None => 1,
        };
        let mut stat = |agreeing: u64| match entropy.byte() % 24 {
            1 => Some(agreeing ^ 1),
            2..8 => None,
            _ => Some(agreeing),
        };
        let stats = SaidStats {
            inserted: stat(stated),
            updated: stat(0),
            deleted: stat(0),
            duplicates_updated: stat(0),
        };
        let mut result = Self {
            columns: vec!["number of rows inserted".to_owned()],
            parts: vec![vec![vec![count.clone()]]],
            stats,
        };
        match entropy.byte() % 24 {
            1 => {
                result.columns.push("number of rows updated".to_owned());
                result.parts[0][0].push(Some("0".to_owned()));
            }
            2 => result.parts[0].push(vec![count]),
            3 => result.parts.push(Vec::new()),
            4 => result.parts.insert(0, Vec::new()),
            _ => {}
        }
        result
    }

    fn with_any_rows(entropy: &mut Entropy<'_>) -> Self {
        let mut columns = Vec::new();
        for _ in 0..=entropy.count(3) {
            columns.push(text(entropy));
        }
        let mut parts = Vec::new();
        for _ in 0..entropy.count(3) {
            let mut rows = Vec::new();
            for _ in 0..entropy.count(3) {
                rows.push(columns.iter().map(|_| cell(entropy)).collect());
            }
            parts.push(rows);
        }
        Self {
            columns,
            parts,
            stats: SaidStats {
                inserted: None,
                updated: Some(entropy.any_u64()),
                deleted: None,
                duplicates_updated: None,
            },
        }
    }

    fn describe(&self, answer: &mut Json) {
        let mut columns = Vec::new();
        for name in &self.columns {
            columns.push(json!({
                "name": name, "type": "text", "length": 16_777_216, "precision": null,
                "scale": null, "nullable": true,
            }));
        }
        let mut parts = Vec::new();
        for rows in &self.parts {
            parts.push(json!({"rowCount": rows.len(), "uncompressedSize": 5}));
        }
        answer["resultSetMetaData"] = json!({
            "format": "jsonv2",
            "numRows": self.parts.iter().map(Vec::len).sum::<usize>(),
            "rowType": columns,
            "partitionInfo": parts,
            "parameters": {"note": SECRET},
        });
        answer["data"] = match self.parts.first() {
            Some(rows) => json!(rows),
            None => json!([]),
        };
        answer["stats"] = json!({
            "numRowsInserted": self.stats.inserted,
            "numRowsUpdated": self.stats.updated,
            "numRowsDeleted": self.stats.deleted,
            "numDuplicateRowsUpdated": self.stats.duplicates_updated,
        });
    }

    fn learned(&self) -> LearnedResult {
        LearnedResult {
            columns: self.columns.clone(),
            parts: self
                .parts
                .iter()
                .map(|rows| rows.len().try_into().expect("64 bits"))
                .collect(),
            first_rows: self.parts.first().cloned().unwrap_or_default(),
            inserted: self.inserted(),
        }
    }

    /// The rows the result says were inserted: the one number of its one row, which nothing beside
    /// it contradicts.
    fn inserted(&self) -> Option<u64> {
        let [rows] = self.parts.as_slice() else {
            return None;
        };
        let [row] = rows.as_slice() else {
            return None;
        };
        let [Some(digits)] = row.as_slice() else {
            return None;
        };
        if digits.is_empty() || !digits.chars().all(|digit| digit.is_ascii_digit()) {
            return None;
        }
        let count: u64 = digits.parse().ok()?;
        let SaidStats {
            inserted,
            updated,
            deleted,
            duplicates_updated,
        } = self.stats;
        let agrees = inserted.is_none_or(|rows| rows == count)
            && updated.is_none_or(|rows| rows == 0)
            && deleted.is_none_or(|rows| rows == 0)
            && duplicates_updated.is_none_or(|rows| rows == 0);
        agrees.then_some(count)
    }
}

/// What was read from an answer.
#[derive(Debug, PartialEq, Eq)]
enum Learned {
    Finished {
        handle: String,
        result: LearnedResult,
    },
    Running(String),
    Failed(OutcomeCodes),
    Unknown,
}

/// What an answer that settles nothing leaves.
#[derive(Debug, PartialEq, Eq)]
struct Unclear {
    error: AnswerError,
    statement: Option<String>,
}

impl Unclear {
    fn of(error: &error_stack::Report<AnswerError>) -> Self {
        let named = error.downcast_ref::<StatementHandle>();
        Self {
            error: error.current_context().clone(),
            statement: named.map(|named| named.as_str().to_owned()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct LearnedResult {
    columns: Vec<String>,
    parts: Vec<u64>,
    first_rows: Vec<Cells>,
    inserted: Option<u64>,
}

fn cells(rows: ResultRows<'_>) -> error_stack::Result<Vec<Cells>, AnswerError> {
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

fn learned(question: Question<'_>, status: StatusCode, body: &str) -> Result<Learned, Unclear> {
    let answer = match StatementAnswer::read(question, status, body.as_bytes()) {
        Ok(answer) => answer,
        Err(error) => return Err(Unclear::of(&error)),
    };
    Ok(match answer {
        StatementAnswer::Finished(result) => Learned::Finished {
            handle: result.handle().as_str().to_owned(),
            result: LearnedResult {
                columns: result
                    .columns()
                    .iter()
                    .cloned()
                    .map(Cow::into_owned)
                    .collect(),
                parts: result.parts().to_vec(),
                first_rows: cells(result.first_rows()).expect("the rows are as described"),
                inserted: result.inserted_rows().ok(),
            },
        },
        StatementAnswer::Running(handle) => Learned::Running(handle.as_str().to_owned()),
        StatementAnswer::Failed(codes) => Learned::Failed(codes),
        StatementAnswer::Unknown => Learned::Unknown,
    })
}

fn asked() -> StatementHandle {
    StatementHandle::parse(ASKED).expect("the text is a handle")
}

fn check(bytes: &[u8]) {
    let (style, said) = bytes.split_at(bytes.len() / 4);
    let said = Said::generated(&mut Entropy::new(said));
    let status = said.status();
    let body = Writer::written(&said.document(), style);
    assert_eq!(
        learned(Question::Submission, status, &body),
        said.meaning(false).map_err(|error| said.unclear(error)),
        "{status} {body}"
    );
    assert_eq!(
        learned(Question::Status(&asked()), status, &body),
        said.meaning(true).map_err(|error| said.unclear(error)),
        "{status} {body}"
    );
    let cancellation = CancellationAnswer::read(status, body.as_bytes());
    assert_eq!(
        cancellation.map_err(|error| error.current_context().clone()),
        said.meaning_for_cancellation(),
        "{status} {body}"
    );
    for rows in said.result.parts.iter().skip(1) {
        let body = Writer::written(&json!({ "data": rows }), style);
        let columns = said.result.columns.len();
        let count = rows.len().try_into().expect("64 bits");
        let part = ResultRows::of_further_part(StatusCode::OK, body.as_bytes(), columns, count);
        let part = part.expect("the answer holds rows");
        assert_eq!(
            cells(part).expect("the rows are as described"),
            *rows,
            "{body}"
        );
    }
}

/// Every answer the SQL API documents, written in any form JSON allows, means the same to each
/// request as it says: what became of the statement, its result cell for cell, how many rows an
/// insert wrote, or which kind of refusal it is. One that says nothing clear about the result still
/// says which statement can be asked about.
#[test]
fn bolero_every_documented_answer_is_read_as_what_it_says() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .for_each(check);
}

/// The members of an object, each still as it is written.
struct Members<'a>(BTreeMap<String, &'a RawValue>);

impl<'a> Members<'a> {
    fn of(text: &'a str) -> Self {
        Self(serde_json::from_str(text).expect("what was read is an object"))
    }

    fn get<T: Deserialize<'a>>(&self, name: &str) -> Option<T> {
        let value: Option<T> = serde_json::from_str(self.0.get(name)?.get())
            .expect("what was read has the form of its member");
        value
    }

    fn object(&self, name: &str) -> Self {
        Self::of(self.0.get(name).expect("the member was read").get())
    }

    fn objects(&self, name: &str) -> Vec<Self> {
        let objects: Vec<&RawValue> = self.get(name).expect("the member was read");
        objects
            .into_iter()
            .map(|object| Self::of(object.get()))
            .collect()
    }
}

/// Holds what was read from an answer to what another reading of the same text finds in it.
fn check_claims(question: Question<'_>, status: u16, body: &[u8], answer: &StatementAnswer<'_>) {
    let is_asked_about = |handle: &StatementHandle| match question {
        Question::Submission => true,
        Question::Status(asked) => handle == asked,
    };
    let asks_status = matches!(question, Question::Status(_));
    if status == 404 {
        assert!(asks_status && matches!(answer, StatementAnswer::Unknown));
        return;
    }
    // Only a member nobody reads can hold bytes that are no text.
    let text = String::from_utf8_lossy(body);
    let members = Members::of(&text);
    let handle: Option<String> = members.get("statementHandle");
    let code: Option<String> = members.get("code");
    let is_failure = status == 422 || (status == 408 && !asks_status);
    match answer {
        StatementAnswer::Finished(result) => {
            assert_eq!(status, 200);
            assert_eq!(handle.as_deref(), Some(result.handle().as_str()));
            assert!(is_asked_about(result.handle()));
            assert_ne!(code.as_deref(), Some("391908"));
            check_result(result, &members);
        }
        StatementAnswer::Running(running) => {
            assert!(status == 202 || status == 429);
            assert_eq!(handle.as_deref(), Some(running.as_str()));
            assert!(is_asked_about(running));
        }
        StatementAnswer::Failed(codes) => {
            assert!(is_failure);
            let named = handle.expect("a statement that failed has a name");
            assert!(!asks_status || named == ASKED);
            assert_ne!(code.as_deref(), Some("000709"));
            let sql_state: Option<String> = members.get("sqlState");
            assert_eq!(codes.code, kept(code.as_deref()));
            assert_eq!(codes.sql_state, kept(sql_state.as_deref()));
        }
        StatementAnswer::Unknown => {
            assert!(is_failure);
            assert_eq!(code.as_deref(), Some("000709"));
        }
    }
}

fn check_result(result: &StatementResult<'_>, members: &Members<'_>) {
    let description = members.object("resultSetMetaData");
    assert_eq!(
        description.get::<String>("format").as_deref(),
        Some("jsonv2")
    );
    let mut columns: Vec<String> = Vec::new();
    for column in description.objects("rowType") {
        columns.push(column.get("name").expect("a column has a name"));
    }
    assert_eq!(result.columns(), columns);
    let mut parts: Vec<u64> = Vec::new();
    for part in description.objects("partitionInfo") {
        parts.push(part.get("rowCount").expect("a part has a number of rows"));
    }
    assert_eq!(result.parts(), parts);
    let rows: u64 = description.get("numRows").expect("the rows are counted");
    let in_parts: u128 = parts.iter().copied().map(u128::from).sum();
    assert_eq!(u128::from(rows), in_parts);

    let first_rows = cells(result.first_rows());
    let inserted = result.inserted_rows();
    let first_rows = match first_rows {
        Ok(rows) => rows,
        Err(error) => {
            assert!(inserted.is_err());
            assert_shows_no_secret(&error);
            return;
        }
    };
    assert_eq!(
        members.get::<Vec<Cells>>("data").as_ref(),
        Some(&first_rows)
    );
    assert!(first_rows.iter().all(|row| row.len() == columns.len()));
    let described = parts.first().copied().unwrap_or(0);
    assert_eq!(u64::try_from(first_rows.len()).expect("64 bits"), described);
    match inserted {
        Ok(count) => {
            assert_eq!(columns.len(), 1);
            assert_eq!(parts, [1]);
            let count_text = first_rows[0][0]
                .as_deref()
                .expect("a count is no missing value");
            assert!(count_text.chars().all(|digit| digit.is_ascii_digit()));
            assert_eq!(count_text.parse(), Ok(count));
            let Some(stats) = members.get::<&RawValue>("stats") else {
                return;
            };
            let stats = Members::of(stats.get());
            let agrees = |name: &str, rows: u64| {
                assert!(
                    stats.get(name).is_none_or(|stated: u64| stated == rows),
                    "{name}"
                );
            };
            agrees("numRowsInserted", count);
            agrees("numRowsUpdated", 0);
            agrees("numRowsDeleted", 0);
            agrees("numDuplicateRowsUpdated", 0);
        }
        Err(error) => assert_shows_no_secret(&error),
    }
}

fn assert_shows_no_secret(error: &error_stack::Report<AnswerError>) {
    let shown = format!("{error:#} {error:?}");
    assert!(!shown.contains(SECRET), "{shown}");
}

/// Puts another value in one place of `value`.
fn alter(value: &mut Json, entropy: &mut Entropy<'_>) {
    let inner = match value {
        Json::Object(members) if !members.is_empty() => {
            let place = entropy.count(members.len() - 1);
            members.values_mut().nth(place)
        }
        Json::Array(elements) if !elements.is_empty() => {
            let place = entropy.count(elements.len() - 1);
            elements.get_mut(place)
        }
        _ => None,
    };
    if let Some(inner) = inner
        && entropy.byte() % 8 != 1
    {
        return alter(inner, entropy);
    }
    let one_row = json!([["1"]]);
    *value = entropy.pick([
        Json::Null,
        json!(true),
        json!(0),
        json!(1),
        json!(2),
        json!(-1),
        json!(1.0),
        json!(u64::MAX),
        json!(""),
        json!("1"),
        json!(SECRET),
        json!([]),
        json!([null]),
        json!({}),
        one_row,
    ]);
}

/// Damages the text of an answer in one place.
fn damage(body: &mut Vec<u8>, entropy: &mut Entropy<'_>) {
    let pieces: [&[u8]; 16] = [
        b"\"",
        b"\\",
        b"{",
        b"}",
        b"[",
        b"]",
        b",",
        b":",
        b"null",
        b"0",
        b"-",
        b"\\ud800",
        b"\0",
        b"\xFF",
        b"\"code\":\"000709\",",
        b"\"statementHandle\":null,",
    ];
    let from = entropy.count(body.len());
    let to = from + entropy.count((body.len() - from).min(40));
    match entropy.byte() % 4 {
        0 => body.truncate(from),
        1 => drop(body.drain(from..to)),
        2 => drop(body.splice(from..from, entropy.pick(pieces).iter().copied())),
        _ => {
            let repeated = body[from..to].to_vec();
            let place = entropy.count(body.len());
            drop(body.splice(place..place, repeated));
        }
    }
}

fn check_broken(bytes: &[u8]) {
    let (style, rest) = bytes.split_at(bytes.len() / 4);
    let (changes, said) = rest.split_at(rest.len() / 3);
    let changes = &mut Entropy::new(changes);
    let body = if changes.byte() % 8 == 1 {
        said.to_vec()
    } else {
        let mut document = Said::generated(&mut Entropy::new(said)).document();
        for _ in 0..changes.count(2) {
            alter(&mut document, changes);
        }
        let mut body = Writer::written(&document, style).into_bytes();
        for _ in 0..changes.count(2) {
            damage(&mut body, changes);
        }
        body
    };
    for status in [200, 202, 401, 404, 408, 413, 422, 429, 500] {
        let code = StatusCode::from_u16(status).expect("the number is a status");
        for question in [Question::Submission, Question::Status(&asked())] {
            match StatementAnswer::read(question, code, &body) {
                Ok(answer) => check_claims(question, status, &body, &answer),
                Err(error) => {
                    assert_shows_no_secret(&error);
                    let Some(named) = Unclear::of(&error).statement else {
                        continue;
                    };
                    assert_eq!(status, 200);
                    let text = String::from_utf8_lossy(&body);
                    let handle: Option<String> = Members::of(&text).get("statementHandle");
                    assert_eq!(handle.as_ref(), Some(&named));
                    let asks_status = matches!(question, Question::Status(_));
                    assert!(!asks_status || named == ASKED);
                }
            }
        }
        if let Err(error) = CancellationAnswer::read(code, &body) {
            assert_shows_no_secret(&error);
        }
        let part = ResultRows::of_further_part(code, &body, 1, 1);
        match part.and_then(cells) {
            Ok(rows) => {
                let text = String::from_utf8_lossy(&body);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].len(), 1);
                assert_eq!(Members::of(&text).get::<Vec<Cells>>("data"), Some(rows));
            }
            Err(error) => assert_shows_no_secret(&error),
        }
    }
}

/// A body that is no answer, or an answer that was cut, damaged or altered, is refused or read as
/// no more than it still says, and nothing it holds shows in the refusal.
#[test]
fn bolero_a_broken_answer_is_never_read_as_more_than_it_says() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(768)
        .for_each(check_broken);
}
